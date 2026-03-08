"""NiFi flow reconciliation logic."""

from __future__ import annotations

import logging
import re
import time
from dataclasses import dataclass
from typing import Any

from nifi_client import NifiClient


logger = logging.getLogger(__name__)

CLIENT_ID = "wiki-nifi-bootstrap"
DBCP_SERVICE_NAME = "Postgres DBCP"
JSON_READER_SERVICE_NAME = "Wiki Json Reader"
LISTEN_PROCESSOR_NAME = "Receive Wiki Records"
SINK_PROCESSOR_NAME = "Write Wiki Records to Postgres"
LEGACY_PROCESSOR_NAMES = ("Receive Wiki SQL", "Write Wiki SQL to Postgres")
STATE_WAIT_TIMEOUT_SECONDS = 90


@dataclass(frozen=True)
class FlowConfig:
    """Configuration values needed to reconcile the NiFi flow."""

    listen_port: str
    base_path: str
    table_name: str
    upsert_keys: str
    jdbc_url: str
    db_user: str
    db_password: str


def wait_for_nifi(client: NifiClient, timeout_seconds: int):
    """Wait until NiFi API accepts auth and root flow calls."""
    deadline = time.time() + timeout_seconds
    while True:
        try:
            client.authenticate()
            client.request_json("GET", "/flow/process-groups/root")
            logger.info("Connected to NiFi API")
            return
        except Exception as exc:
            if time.time() >= deadline:
                raise RuntimeError(f"Timed out waiting for NiFi: {exc}") from exc
            logger.info("Waiting for NiFi API: %s", exc)
            time.sleep(5)


def normalize_key(value: str) -> str:
    """Normalize property names for robust descriptor matching."""
    return re.sub(r"[^a-z0-9]", "", value.lower())


def resolve_descriptor_key(
    descriptors: dict[str, Any],
    aliases: list[str],
    *,
    required: bool = True,
) -> str | None:
    """Resolve a descriptor key using alias matching."""
    normalized_to_actual = {
        normalize_key(descriptor_name): descriptor_name
        for descriptor_name in descriptors.keys()
    }
    for alias in aliases:
        match = normalized_to_actual.get(normalize_key(alias))
        if match is not None:
            return match
    if required:
        raise RuntimeError(f"Could not resolve required descriptor for aliases: {aliases}")
    return None


def resolve_allowable_value(
    descriptor: dict[str, Any],
    aliases: list[str],
    *,
    required: bool = True,
) -> str | None:
    """Resolve a valid allowable value by alias against value/display name."""
    normalized_to_actual: dict[str, str] = {}
    for option in descriptor.get("allowableValues") or []:
        allowable = option.get("allowableValue") or {}
        value = allowable.get("value")
        display_name = allowable.get("displayName")
        if value:
            normalized_to_actual[normalize_key(value)] = value
        if display_name:
            normalized_to_actual[normalize_key(display_name)] = value or display_name

    for alias in aliases:
        match = normalized_to_actual.get(normalize_key(alias))
        if match is not None:
            return match

    if required:
        raise RuntimeError(f"Could not resolve allowable value for aliases: {aliases}")
    return None


def get_root_id(client: NifiClient) -> str:
    """Return the root process group identifier."""
    body = client.request_json("GET", "/flow/process-groups/root")
    return body.get("processGroupFlow", {}).get("id", "root")


def flow_for_group(client: NifiClient, root_id: str) -> dict[str, Any]:
    """Fetch process-group flow payload."""
    body = client.request_json("GET", f"/flow/process-groups/{root_id}")
    return body.get("processGroupFlow", {}).get("flow", {})


def list_processors(client: NifiClient, root_id: str) -> list[dict[str, Any]]:
    """List processors in a process group."""
    return flow_for_group(client, root_id).get("processors", [])


def list_connections(client: NifiClient, root_id: str) -> list[dict[str, Any]]:
    """List connections in a process group."""
    return flow_for_group(client, root_id).get("connections", [])


def list_controller_services(client: NifiClient, root_id: str) -> list[dict[str, Any]]:
    """List controller services in a process group."""
    body = client.request_json("GET", f"/flow/process-groups/{root_id}/controller-services")
    return body.get("controllerServices", [])


def get_processor_by_name(
    client: NifiClient, root_id: str, name: str
) -> dict[str, Any] | None:
    """Find processor entity by display name."""
    for processor in list_processors(client, root_id):
        component = processor.get("component", {})
        if component.get("name") == name:
            return processor
    return None


def get_controller_service_by_name(
    client: NifiClient, root_id: str, name: str
) -> dict[str, Any] | None:
    """Find controller service entity by display name."""
    for service in list_controller_services(client, root_id):
        component = service.get("component", {})
        if component.get("name") == name:
            return service
    return None


def get_processor_entity(client: NifiClient, processor_id: str) -> dict[str, Any]:
    """Fetch full processor entity."""
    return client.request_json("GET", f"/processors/{processor_id}")


def get_controller_service_entity(client: NifiClient, service_id: str) -> dict[str, Any]:
    """Fetch full controller service entity."""
    return client.request_json("GET", f"/controller-services/{service_id}")


def set_processor_state(client: NifiClient, processor_id: str, state: str):
    """Transition processor run state when needed."""
    entity = get_processor_entity(client, processor_id)
    current_state = entity.get("component", {}).get("state")
    if current_state != state:
        payload = {
            "revision": {
                "version": entity["revision"]["version"],
                "clientId": entity["revision"].get("clientId", CLIENT_ID),
            },
            "state": state,
        }
        client.request_json_with_fallback(
            "PUT",
            paths=[
                f"/flow/processors/{processor_id}/run-status",
                f"/processors/{processor_id}/run-status",
            ],
            payload=payload,
        )
    wait_for_processor_state(client=client, processor_id=processor_id, state=state)


def wait_for_processor_state(client: NifiClient, processor_id: str, state: str):
    """Wait until processor reaches desired state, failing fast on invalid configs."""
    deadline = time.time() + STATE_WAIT_TIMEOUT_SECONDS
    while True:
        entity = get_processor_entity(client, processor_id)
        component = entity.get("component", {})
        current_state = component.get("state")
        if current_state == state:
            return
        if state == "RUNNING" and current_state == "INVALID":
            errors = component.get("validationErrors") or []
            raise RuntimeError(
                f"Processor {component.get('name', processor_id)} invalid: {errors}"
            )
        if time.time() >= deadline:
            raise RuntimeError(
                f"Timed out waiting for processor {processor_id} to reach state {state}; "
                f"current={current_state}"
            )
        time.sleep(1)


def is_controller_service_transitionally_desired(
    current_state: str | None, desired_state: str
) -> bool:
    """Return whether current state is already moving toward desired state."""
    if desired_state == "ENABLED":
        return current_state in {"ENABLED", "ENABLING"}
    if desired_state == "DISABLED":
        return current_state in {"DISABLED", "DISABLING"}
    return current_state == desired_state


def wait_for_controller_service_state(client: NifiClient, service_id: str, state: str):
    """Wait until controller service reaches desired state."""
    deadline = time.time() + STATE_WAIT_TIMEOUT_SECONDS
    while True:
        entity = get_controller_service_entity(client, service_id)
        component = entity.get("component", {})
        current_state = component.get("state")
        if current_state == state:
            return
        if time.time() >= deadline:
            errors = component.get("validationErrors") or []
            raise RuntimeError(
                f"Timed out waiting for controller service {service_id} to reach state "
                f"{state}; current={current_state}; validationErrors={errors}"
            )
        time.sleep(1)


def set_controller_service_state(client: NifiClient, service_id: str, state: str):
    """Transition controller service state when needed."""
    entity = get_controller_service_entity(client, service_id)
    current_state = entity.get("component", {}).get("state")
    if not is_controller_service_transitionally_desired(current_state, state):
        payload = {
            "revision": {
                "version": entity["revision"]["version"],
                "clientId": entity["revision"].get("clientId", CLIENT_ID),
            },
            "state": state,
        }
        client.request_json_with_fallback(
            "PUT",
            paths=[
                f"/flow/controller/controller-services/{service_id}/run-status",
                f"/flow/controller-services/{service_id}/run-status",
                f"/controller-services/{service_id}/run-status",
            ],
            payload=payload,
        )
    wait_for_controller_service_state(client=client, service_id=service_id, state=state)


def create_processor(
    client: NifiClient,
    root_id: str,
    name: str,
    type_name: str,
    x: float,
    y: float,
) -> dict[str, Any]:
    """Create a processor in the root process group."""
    payload = {
        "revision": {"version": 0, "clientId": CLIENT_ID},
        "component": {
            "name": name,
            "type": type_name,
            "position": {"x": x, "y": y},
        },
    }
    return client.request_json(
        "POST", f"/process-groups/{root_id}/processors", payload=payload
    )


def create_controller_service(
    client: NifiClient,
    root_id: str,
    name: str,
    type_name: str,
) -> dict[str, Any]:
    """Create a controller service in the root process group."""
    payload = {
        "revision": {"version": 0, "clientId": CLIENT_ID},
        "component": {
            "name": name,
            "type": type_name,
        },
    }
    return client.request_json(
        "POST", f"/process-groups/{root_id}/controller-services", payload=payload
    )


def update_processor(
    client: NifiClient,
    processor_id: str,
    properties: dict[str, str],
    *,
    scheduling_period: str | None = None,
    auto_terminated_relationships: list[str] | None = None,
) -> dict[str, Any]:
    """Stop, update and return processor entity."""
    set_processor_state(client=client, processor_id=processor_id, state="STOPPED")
    entity = get_processor_entity(client, processor_id)
    component = entity["component"]
    config = component.get("config", {})
    merged_properties = dict(config.get("properties", {}))
    merged_properties.update(properties)

    updated_config: dict[str, Any] = {"properties": merged_properties}
    if scheduling_period is not None:
        updated_config["schedulingPeriod"] = scheduling_period
    if auto_terminated_relationships is not None:
        updated_config["autoTerminatedRelationships"] = auto_terminated_relationships

    payload = {
        "revision": {
            "version": entity["revision"]["version"],
            "clientId": entity["revision"].get("clientId", CLIENT_ID),
        },
        "component": {
            "id": component["id"],
            "config": updated_config,
        },
    }
    return client.request_json("PUT", f"/processors/{processor_id}", payload=payload)


def update_controller_service(
    client: NifiClient,
    service_id: str,
    properties: dict[str, str],
) -> dict[str, Any]:
    """Disable, update and return controller service entity."""
    set_controller_service_state(client=client, service_id=service_id, state="DISABLED")
    entity = get_controller_service_entity(client, service_id)
    component = entity["component"]
    merged_properties = dict(component.get("properties", {}))
    merged_properties.update(properties)

    payload = {
        "revision": {
            "version": entity["revision"]["version"],
            "clientId": entity["revision"].get("clientId", CLIENT_ID),
        },
        "component": {
            "id": component["id"],
            "properties": merged_properties,
        },
    }
    return client.request_json("PUT", f"/controller-services/{service_id}", payload=payload)


def relationship_names(entity: dict[str, Any]) -> list[str]:
    """Extract relationship names from a processor entity."""
    rels = entity.get("component", {}).get("relationships", [])
    return [rel["name"] for rel in rels if "name" in rel]


def create_connection(
    client: NifiClient,
    root_id: str,
    source_id: str,
    destination_id: str,
    relationship: str,
):
    """Create connection from source to destination processor."""
    payload = {
        "revision": {"version": 0, "clientId": CLIENT_ID},
        "component": {
            "source": {"id": source_id, "type": "PROCESSOR", "groupId": root_id},
            "destination": {
                "id": destination_id,
                "type": "PROCESSOR",
                "groupId": root_id,
            },
            "selectedRelationships": [relationship],
            "backPressureObjectThreshold": 10000,
            "backPressureDataSizeThreshold": "1 GB",
            "flowFileExpiration": "0 sec",
        },
    }
    client.request_json("POST", f"/process-groups/{root_id}/connections", payload=payload)


def delete_connection(client: NifiClient, connection_entity: dict[str, Any]):
    """Delete a connection entity."""
    connection_id = connection_entity["id"]
    revision = connection_entity.get("revision") or {}
    if "version" not in revision:
        fetched = client.request_json("GET", f"/connections/{connection_id}")
        revision = fetched["revision"]
    client.request_json(
        "DELETE",
        f"/connections/{connection_id}",
        params={
            "version": revision["version"],
            "clientId": revision.get("clientId", CLIENT_ID),
            "disconnectedNodeAcknowledged": "false",
        },
    )


def delete_processor(client: NifiClient, root_id: str, processor_id: str):
    """Delete processor and related connections."""
    for connection in list_connections(client, root_id):
        component = connection.get("component", {})
        source = component.get("source", {})
        destination = component.get("destination", {})
        if source.get("id") == processor_id or destination.get("id") == processor_id:
            delete_connection(client, connection)

    set_processor_state(client=client, processor_id=processor_id, state="STOPPED")
    entity = get_processor_entity(client, processor_id)
    client.request_json(
        "DELETE",
        f"/processors/{processor_id}",
        params={
            "version": entity["revision"]["version"],
            "clientId": entity["revision"].get("clientId", CLIENT_ID),
            "disconnectedNodeAcknowledged": "false",
        },
    )


def ensure_processor(
    client: NifiClient,
    root_id: str,
    name: str,
    type_name: str,
    x: float,
    y: float,
) -> dict[str, Any]:
    """Ensure processor exists with requested name and type."""
    existing = get_processor_by_name(client, root_id, name)
    if existing is not None:
        existing_type = existing.get("component", {}).get("type")
        if existing_type == type_name:
            return existing
        logger.info("Replacing processor %s (type=%s -> %s)", name, existing_type, type_name)
        delete_processor(client, root_id, existing["component"]["id"])

    return create_processor(
        client=client,
        root_id=root_id,
        name=name,
        type_name=type_name,
        x=x,
        y=y,
    )


def ensure_controller_service(
    client: NifiClient,
    root_id: str,
    name: str,
    type_name: str,
) -> dict[str, Any]:
    """Ensure controller service exists with requested name and type."""
    existing = get_controller_service_by_name(client, root_id, name)
    if existing is not None:
        return existing
    return create_controller_service(
        client=client,
        root_id=root_id,
        name=name,
        type_name=type_name,
    )


def plan_connection_reconciliation(
    connections: list[dict[str, Any]],
    source_id: str,
    destination_id: str,
    relationship: str,
) -> tuple[list[str], bool]:
    """Return connection ids to delete and whether desired link needs creation."""
    to_delete: list[str] = []
    found_desired = False
    for connection in connections:
        component = connection.get("component", {})
        source = component.get("source", {})
        destination = component.get("destination", {})
        selected_relationships = component.get("selectedRelationships", [])
        if source.get("id") != source_id:
            continue
        if relationship not in selected_relationships:
            continue
        if destination.get("id") == destination_id:
            found_desired = True
        else:
            to_delete.append(connection["id"])
    return to_delete, not found_desired


def cleanup_legacy_processors(client: NifiClient, root_id: str):
    """Remove legacy processor names from older SQL-based flow revisions."""
    for legacy_name in LEGACY_PROCESSOR_NAMES:
        processor = get_processor_by_name(client, root_id, legacy_name)
        if processor is None:
            continue
        logger.info("Removing legacy processor: %s", legacy_name)
        delete_processor(client, root_id, processor["component"]["id"])


def configure_dbcp_service(
    client: NifiClient,
    root_id: str,
    jdbc_url: str,
    db_user: str,
    db_password: str,
) -> str:
    """Ensure DBCP service exists and is enabled."""
    service = ensure_controller_service(
        client=client,
        root_id=root_id,
        name=DBCP_SERVICE_NAME,
        type_name="org.apache.nifi.dbcp.DBCPConnectionPool",
    )
    service_id = service["component"]["id"]
    service_entity = get_controller_service_entity(client, service_id)
    descriptors = service_entity.get("component", {}).get("descriptors", {})
    properties = {
        resolve_descriptor_key(descriptors, ["Database Connection URL"]): jdbc_url,
        resolve_descriptor_key(descriptors, ["Database Driver Class Name"]): "org.postgresql.Driver",
        resolve_descriptor_key(descriptors, ["Database User"]): db_user,
        resolve_descriptor_key(descriptors, ["Password"]): db_password,
    }
    update_controller_service(client=client, service_id=service_id, properties=properties)
    set_controller_service_state(client=client, service_id=service_id, state="ENABLED")
    return service_id


def configure_json_reader_service(client: NifiClient, root_id: str) -> str:
    """Ensure JSON record reader controller service exists and is enabled."""
    service = ensure_controller_service(
        client=client,
        root_id=root_id,
        name=JSON_READER_SERVICE_NAME,
        type_name="org.apache.nifi.json.JsonTreeReader",
    )
    service_id = service["component"]["id"]
    service_entity = get_controller_service_entity(client, service_id)
    descriptors = service_entity.get("component", {}).get("descriptors", {})

    properties: dict[str, str] = {}
    schema_access_key = resolve_descriptor_key(
        descriptors, ["Schema Access Strategy"], required=False
    )
    if schema_access_key is not None:
        properties[schema_access_key] = resolve_allowable_value(
            descriptors.get(schema_access_key, {}),
            ["infer-schema", "Infer Schema"],
        )

    timestamp_key = resolve_descriptor_key(descriptors, ["Timestamp Format"], required=False)
    if timestamp_key is not None:
        properties[timestamp_key] = "yyyy-MM-dd'T'HH:mm:ssX"

    if properties:
        update_controller_service(client=client, service_id=service_id, properties=properties)
    set_controller_service_state(client=client, service_id=service_id, state="ENABLED")
    return service_id


def configure_listen_processor(
    client: NifiClient,
    root_id: str,
    listen_port: str,
    base_path: str,
) -> str:
    """Ensure ListenHTTP processor exists and is configured."""
    processor = ensure_processor(
        client=client,
        root_id=root_id,
        name=LISTEN_PROCESSOR_NAME,
        type_name="org.apache.nifi.processors.standard.ListenHTTP",
        x=80.0,
        y=120.0,
    )
    processor_id = processor["component"]["id"]
    entity = get_processor_entity(client, processor_id)
    descriptors = entity.get("component", {}).get("config", {}).get("descriptors", {})
    auto_terminated = [name for name in relationship_names(entity) if name != "success"]
    properties = {
        resolve_descriptor_key(descriptors, ["Listening Port"]): listen_port,
        resolve_descriptor_key(descriptors, ["Base Path"]): base_path,
    }
    update_processor(
        client=client,
        processor_id=processor_id,
        properties=properties,
        scheduling_period="0 sec",
        auto_terminated_relationships=auto_terminated,
    )
    return processor_id


def configure_sink_processor(
    client: NifiClient,
    root_id: str,
    dbcp_service_id: str,
    json_reader_service_id: str,
    table_name: str,
    upsert_keys: str,
) -> str:
    """Ensure PutDatabaseRecord processor exists and is configured."""
    processor = ensure_processor(
        client=client,
        root_id=root_id,
        name=SINK_PROCESSOR_NAME,
        type_name="org.apache.nifi.processors.standard.PutDatabaseRecord",
        x=420.0,
        y=120.0,
    )
    processor_id = processor["component"]["id"]
    entity = get_processor_entity(client, processor_id)
    descriptors = entity.get("component", {}).get("config", {}).get("descriptors", {})
    auto_terminated = relationship_names(entity)

    database_type_key = resolve_descriptor_key(descriptors, ["Database Type"], required=False)
    statement_type_key = resolve_descriptor_key(descriptors, ["Statement Type"])
    translate_fields_key = resolve_descriptor_key(
        descriptors, ["Translate Field Names"], required=False
    )
    unmatched_columns_key = resolve_descriptor_key(
        descriptors, ["Unmatched Column Behavior"], required=False
    )

    properties = {
        resolve_descriptor_key(
            descriptors,
            ["Database Connection Pooling Service", "JDBC Connection Pool"],
        ): dbcp_service_id,
        resolve_descriptor_key(descriptors, ["Record Reader"]): json_reader_service_id,
        resolve_descriptor_key(descriptors, ["Table Name"]): table_name,
        statement_type_key: resolve_allowable_value(
            descriptors.get(statement_type_key, {}),
            ["UPSERT"],
        ),
        resolve_descriptor_key(descriptors, ["Update Keys"]): upsert_keys,
    }
    if database_type_key is not None:
        properties[database_type_key] = resolve_allowable_value(
            descriptors.get(database_type_key, {}),
            ["PostgreSQL", "Postgres"],
        )
    if translate_fields_key is not None:
        properties[translate_fields_key] = resolve_allowable_value(
            descriptors.get(translate_fields_key, {}),
            ["false"],
        )
    if unmatched_columns_key is not None:
        properties[unmatched_columns_key] = resolve_allowable_value(
            descriptors.get(unmatched_columns_key, {}),
            ["Ignore Unmatched Columns"],
        )

    update_processor(
        client=client,
        processor_id=processor_id,
        properties=properties,
        scheduling_period="0 sec",
        auto_terminated_relationships=auto_terminated,
    )
    return processor_id


def reconcile_connection(
    client: NifiClient,
    root_id: str,
    source_id: str,
    destination_id: str,
    relationship: str,
):
    """Ensure one canonical connection exists from source to destination."""
    connections = list_connections(client, root_id)
    to_delete, should_create = plan_connection_reconciliation(
        connections=connections,
        source_id=source_id,
        destination_id=destination_id,
        relationship=relationship,
    )

    if to_delete:
        index = {connection["id"]: connection for connection in connections}
        for connection_id in to_delete:
            delete_connection(client, index[connection_id])

    if should_create:
        create_connection(
            client=client,
            root_id=root_id,
            source_id=source_id,
            destination_id=destination_id,
            relationship=relationship,
        )


def reconcile_flow(client: NifiClient, config: FlowConfig):
    """Reconcile NiFi flow to the desired record-based ingestion topology."""
    root_id = get_root_id(client)
    logger.info("NiFi root process group id: %s", root_id)

    cleanup_legacy_processors(client=client, root_id=root_id)

    dbcp_service_id = configure_dbcp_service(
        client=client,
        root_id=root_id,
        jdbc_url=config.jdbc_url,
        db_user=config.db_user,
        db_password=config.db_password,
    )
    json_reader_service_id = configure_json_reader_service(client=client, root_id=root_id)

    listen_processor_id = configure_listen_processor(
        client=client,
        root_id=root_id,
        listen_port=config.listen_port,
        base_path=config.base_path,
    )
    sink_processor_id = configure_sink_processor(
        client=client,
        root_id=root_id,
        dbcp_service_id=dbcp_service_id,
        json_reader_service_id=json_reader_service_id,
        table_name=config.table_name,
        upsert_keys=config.upsert_keys,
    )

    reconcile_connection(
        client=client,
        root_id=root_id,
        source_id=listen_processor_id,
        destination_id=sink_processor_id,
        relationship="success",
    )

    set_processor_state(client=client, processor_id=sink_processor_id, state="RUNNING")
    set_processor_state(client=client, processor_id=listen_processor_id, state="RUNNING")
