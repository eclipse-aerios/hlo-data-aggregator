# Copyright (c) 2024 Contributors to the Eclipse Foundation
#
# See the NOTICE file(s) distributed with this work for additional
# information regarding copyright ownership.
#
# This program and the accompanying materials are made available under
# the terms of the Apache License, Version 2.0, which is available at
# https://www.apache.org/licenses/LICENSE-2.0
#
# SPDX-License-Identifier: Apache-2.0

'''
    Protobuf and message-broker related functions.

    The broker is NATS JetStream; this replaces the previous RedPanda/Kafka
    implementation. Function names mirror it (produce_message, reset_producer,
    serialize_to_bytes, parse_from_bytes) so callers only need to update the
    import.
'''
from __future__ import annotations

import asyncio
import json
from concurrent.futures import TimeoutError as FutureTimeoutError
from threading import Lock, Thread
from typing import List, Optional

import nats
from nats import errors as transport_errors
from nats.aio.client import Client as NatsClient
from nats.errors import Error as NatsError
from nats.js import JetStreamContext
from nats.js.api import RetentionPolicy, StorageType, StreamConfig
from nats.js.errors import APIError, NoStreamResponseError, NotFoundError

from app.config import (PRODUCER_TOPIC, STREAM_NAME, STREAM_SUBJECTS,
                        producer_config, DEV)
from app.utils.log import get_app_logger
from app.app_models.protobuf.generated import data_aggregator_pb2 as aggregator
from app.app_models.protobuf.generated import hlo_pb2 as hlo
from app.app_models.api import aeros_continuum as aeros_c
from app.utils import errors

logger = get_app_logger()


###################################################
############ aerOS Pydantic to Protobuf  ##########


def get_proto_envvars(
    payload: List[aeros_c.ServiceComponentKeyValue],
    container_type: str = "Docker",
) -> List[hlo.ServiceComponentKeyValue]:
    """
        get protobuf envVars
    """
    env_vars: List[hlo.ServiceComponentKeyValue] = []
    for item in payload:
        if container_type == "HelmChart" and item.key == "VALUES" and isinstance(item.value, dict):
            # Protobuf/REST values remain strings; avoid encoding existing JSON twice.
            arg = hlo.ServiceComponentKeyValue(key=item.key, value=json.dumps(item.value))
        elif item.value:
            arg = hlo.ServiceComponentKeyValue(key=item.key, value=item.value)
        else:
            arg = hlo.ServiceComponentKeyValue(key=item.key, value="")
        env_vars.append(arg)
    return env_vars


def get_proto_cliargs(
    payload: List[aeros_c.ServiceComponentKeyValue]
) -> List[hlo.ServiceComponentKeyValue]:
    """
        get protobuf cliArgs
    """
    cli_args: List[hlo.ServiceComponentKeyValue] = []
    for item in payload:
        if item.value:
            arg = hlo.ServiceComponentKeyValue(key=item.key, value=item.value)
        else:
            arg = hlo.ServiceComponentKeyValue(key=item.key, value="")
        cli_args.append(arg)
    return cli_args


PROTO_PROTOCOL_MAP = {
    "TCP": hlo.PortProtocol.TCP,  # pylint: disable=no-member
    "UDP": hlo.PortProtocol.UDP,  # pylint: disable=no-member
    "SCTP": hlo.PortProtocol.SCTP,  # pylint: disable=no-member
}


def get_proto_ports(payload: list[aeros_c.NetworkPort]) -> list[hlo.Port]:
    '''
    get a list of aeros_c.NetworkPort and return a list of protobuf Port messages
    
    :param payload: list of NetworkPort which at this time should be of type continuum NetworkPort
    :type payload: list[aeros_c.NetworkPort]
    :return: list of protobuf Port messages
    :rtype: list
    '''
    ports: list[hlo.Port] = []

    for p in payload:
        if not isinstance(p, aeros_c.NetworkPort):
            # at that time it should be NetworkPort, but if not, we can skip it or log a warning
            logger.warning("Expected NetworkPort, got %s. Skipping.", type(p))
            continue

        proto_protocol = PROTO_PROTOCOL_MAP.get(
            (p.portProtocol or "").upper(),
            hlo.PortProtocol.PORT_PROTOCOL_UNSPECIFIED,
        )

        ports.append(hlo.Port(
            number=p.portNumber,
            protocol=proto_protocol,
        ))

    return ports


def get_proto_service(payload: aeros_c.Service) -> hlo.Service:
    """
        get protobuf Service
    """
    service_proto = hlo.Service()
    service_proto.id = payload['id']
    return service_proto


def get_service_component_constraints(
    payload: aeros_c.InfrastructureElementRequirements
) -> hlo.ServiceComponentConstraints:
    """
        get protobuf ServiceComponentConstraints
    """
    service_component_constraints = hlo.ServiceComponentConstraints()
    # If IE is selected leave constraints out and get it from th continuum model
    if not payload.infrastructureElement:
        if payload.requiredCpuUsage:
            service_component_constraints.constraints[
                'requiredCpuUsage'] = payload.requiredCpuUsage
        if payload.requiredRam:
            service_component_constraints.constraints[
                'requiredRam'] = payload.requiredRam
        # Protobuf message ServiceComponentConstraints needs adaptation NOT map<string, float>
        # if payload.cpuArchitecture:
        #     constraints['cpuArchitecture'] = payload.cpuArchitecture
        # if payload.realTimeCapable:
        #     constraints['realTimeCapable'] = payload.realTimeCapable
        # if payload.area:
        #     constraints['area'] = payload.area
    # service_component_constraints.extend(constraints)
    # return constraints
    # print(service_component_constraints)
    return service_component_constraints


def get_proto_domain(payload: aeros_c.Domain) -> hlo.Domain:
    """
        get protobuf domain
    """
    domain_proto = hlo.Domain()
    domain_proto.id = payload.id
    return domain_proto


def get_proto_llo(
        payload: aeros_c.LowLevelOrchestrator) -> hlo.LowLevelOrchestrator:
    """
        get protobuf LLO
    """
    llo_proto = hlo.LowLevelOrchestrator()
    llo_proto.id = payload.id
    llo_proto.orchestration_type = payload.orchestrationType
    llo_proto.domain.id = get_proto_domain(payload.domain).id
    return llo_proto


def get_protobuf_ie(
        payload: aeros_c.InfrastructureElement) -> hlo.InfrastructureElement:
    """
        get protobuf ie
    """
    # print(payload)
    ie_proto = hlo.InfrastructureElement()
    ie_proto.id = payload.id
    ie_proto.total_ram = payload.ramCapacity
    ie_proto.cpu_cores = payload.cpuCores
    ie_proto.avg_power_consumption = payload.avgPowerConsumption
    ie_proto.real_time_capable = payload.realTimeCapable
    ie_proto.current_ram = payload.currentRamUsage
    ie_proto.current_cpu_usage = payload.currentCpuUsage
    ie_proto.current_power_consumption = payload.currentPowerConsumption
    ie_proto.domain.id = get_proto_domain(payload.domain).id
    ie_proto.low_level_orchestrator.MergeFrom(
        get_proto_llo(payload.lowLevelOrchestrator))
    ie_proto.hostname = payload.hostname
    ie_proto.container_technology = payload.containerTechnology
    return ie_proto


def get_service_components(
        payload: aeros_c.ServiceComponent) -> hlo.ServiceComponent:
    """
        get protobuf service components
    """
    service_components_proto = hlo.ServiceComponent()
    # Service COmponents Fields needed in all actions:
    service_components_proto.id = payload.id
    service_components_proto.image = (payload.containerResource or payload.containerImage
                                      if payload.containerType == "HelmChart" else payload.containerImage)
    service_components_proto.containerType = payload.containerType or "Docker"
    service_components_proto.namespace = payload.namespace or ""
    service_components_proto.timeout = payload.timeout or ""
    service_components_proto.service.id = payload.service  # get_proto_service(payload=payload.service)

    # Somethings are only needed when allocating
    if payload.serviceComponentStatus in [
            aeros_c.ServiceComponentStatusEnum.STARTING,
            aeros_c.ServiceComponentStatusEnum.UPDATING,
            aeros_c.ServiceComponentStatusEnum.OVERLOAD
    ]:
        service_components_proto.exposePorts = payload.exposePorts or False
        service_components_proto.isJob = payload.isJob or False
        # Set is_private flag
        service_components_proto.is_private = payload.isPrivate or False  # or default to False
        # Only set credentials if is_private is True
        if payload.isPrivate:
            service_components_proto.credentials.username = payload.repoUsername or ""
            service_components_proto.credentials.password = payload.repoPassword or ""
        service_components_proto.cliArgs.extend(
            get_proto_cliargs(payload=payload.cliArgs or []))
        service_components_proto.envVars.extend(
            get_proto_envvars(payload=payload.envVars or [], container_type=payload.containerType))
        service_components_proto.ports.extend(
            get_proto_ports(payload=payload.networkPorts or []))
        if payload.serviceComponentStatus != aeros_c.ServiceComponentStatusEnum.UPDATING:
            constraints = get_service_component_constraints(
                payload=payload.infrastructureElementRequirements)
            if constraints:
                service_components_proto.service_component_constraints.MergeFrom(
                    constraints)

    # When deleting service IE is already in service component definition
    if payload.serviceComponentStatus in [
            aeros_c.ServiceComponentStatusEnum.REMOVING,
            aeros_c.ServiceComponentStatusEnum.UPDATING,
            aeros_c.ServiceComponentStatusEnum.MIGRATING,
            aeros_c.ServiceComponentStatusEnum.OVERLOAD
    ]:
        selected_ie = get_protobuf_ie(payload=payload.infrastructureElement)
        service_components_proto.infrastructure_element.MergeFrom(selected_ie)

    return service_components_proto


def get_service_component_requirement(
    payload: aeros_c.ServiceComponentRequirement
) -> aggregator.ServiceComponentRequirement:
    """
        get protobuf Service Component Requirments
    """
    scomponent_r = aggregator.ServiceComponentRequirement()
    scomponent = get_service_components(
        payload=payload.service_component_definition)

    scomponent_r.service_component_definition.CopyFrom(scomponent)
    for item in payload.infrastructure_element_candidates:
        ie_candidate = get_protobuf_ie(item)
        scomponent_r.infrastructure_element_candidates.append(ie_candidate)
    return scomponent_r


def create_hloallocator_output(
        payload: aeros_c.HLOAllocatorOutput) -> aggregator.HLOAllocatorOutput:
    """
        Create protobuf message for HLO_ALLOCATOR
    """
    message = aggregator.HLOAllocatorOutput()
    for item in payload:
        # Create a new element in the repeated field
        new_requirement = message.service_component_requirements.add()
        # Populate the new element.
        temp_requirement = get_service_component_requirement(payload=item)
        #  use MergeFrom to copy its content.
        new_requirement.MergeFrom(temp_requirement)

    # message.extend(service_component_requirements)

    return message


###################################################
############ BINARY PROTOBUF  #####################


def create_fake_feinput():
    '''
        For development, create input message
    '''
    message = aggregator.HLOFEInput()
    message.service.id = "urn:ngsi-ld:Service:05"
    return message


_loop: Optional[asyncio.AbstractEventLoop] = None
_loop_thread: Optional[Thread] = None
_producer: Optional[NatsClient] = None
_producer_lock = Lock()
# Only the producer loop uses this lock, including concurrent alert and FE events.
_connect_lock = asyncio.Lock()


# --------------------------------------------------------------------------- #
# Background event loop
# --------------------------------------------------------------------------- #
def _get_loop() -> asyncio.AbstractEventLoop:
    """
    Lazily start a daemon thread running a private event loop. nats-py is
    asyncio-only, and this lets the connection be reused across calls coming
    from synchronous callers (loop.py's consumer loop, routers.py).
    """
    global _loop, _loop_thread

    if _loop is None:
        with _producer_lock:
            if _loop is None:
                loop = asyncio.new_event_loop()
                thread = Thread(target=loop.run_forever,
                                name="nats-producer-loop",
                                daemon=True)
                thread.start()
                _loop, _loop_thread = loop, thread
                logger.info("NATS producer event loop started")

    return _loop


def _run(coro, timeout: float):
    """
    Run a coroutine on the background loop and block until it finishes.
    """
    future = asyncio.run_coroutine_threadsafe(coro, _get_loop())
    try:
        return future.result(timeout=timeout)
    except FutureTimeoutError:
        future.cancel()
        raise


# --------------------------------------------------------------------------- #
# Connection management (runs on the background loop)
# --------------------------------------------------------------------------- #
async def _ensure_stream(js: JetStreamContext) -> None:
    """
    Make sure the stream exists and covers PRODUCER_TOPIC (idempotent).
    """
    subjects = list(STREAM_SUBJECTS)
    if PRODUCER_TOPIC and PRODUCER_TOPIC not in subjects:
        subjects.append(PRODUCER_TOPIC)

    try:
        info = await js.stream_info(STREAM_NAME)
    except NotFoundError:
        await js.add_stream(
            StreamConfig(
                name=STREAM_NAME,
                subjects=subjects,
                retention=RetentionPolicy.WORK_QUEUE,
                storage=StorageType.FILE,
            ))
        logger.info("NATS stream %s created with subjects %s", STREAM_NAME,
                    subjects)
        return

    existing = list(info.config.subjects or [])
    if PRODUCER_TOPIC and PRODUCER_TOPIC not in existing:
        info.config.subjects = existing + [PRODUCER_TOPIC]
        await js.update_stream(info.config)
        logger.info("NATS stream %s updated to include subject %s",
                    STREAM_NAME, PRODUCER_TOPIC)


async def _connect() -> NatsClient:
    nc = await nats.connect(
        servers=producer_config['bootstrap.servers'],
        name=producer_config['client.id'],
        connect_timeout=producer_config['connect.timeout'],
        max_reconnect_attempts=producer_config['max.reconnect.attempts'],
        error_cb=_on_error,
        disconnected_cb=_on_disconnected,
        reconnected_cb=_on_reconnected,
    )
    try:
        await _ensure_stream(nc.jetstream())
    except (Exception, asyncio.CancelledError):
        # The connection is not cached yet, so reset_producer cannot drain it.
        try:
            await nc.close()
        except Exception as ex:
            logger.warning("NATS close failed after stream setup failure: %s", ex)
        raise
    return nc


async def _on_error(ex: Exception) -> None:
    logger.error("NATS client error: %s", ex)


async def _on_disconnected() -> None:
    logger.warning("NATS client disconnected")


async def _on_reconnected() -> None:
    logger.info("NATS client reconnected")


async def _get_producer_async() -> NatsClient:
    """
    Lazily initialize and reuse a single NATS connection.
    """
    global _producer

    async with _connect_lock:
        if _producer is not None and not _producer.is_closed:
            return _producer
        try:
            _producer = await _connect()
            logger.info("NATS producer initialized (%s)",
                        producer_config['bootstrap.servers'])
        except Exception as ex:
            _producer = None
            if _retryable_publication_error(ex):
                raise RetryablePublicationError(f"Failed to initialize NATS producer: {ex}") from ex
            raise errors.ServiceUnavailableError(
                f"Failed to initialize NATS producer: {ex}") from ex

        return _producer


async def _close_producer_async() -> None:
    global _producer

    nc, _producer = _producer, None
    if nc is None or nc.is_closed:
        return
    try:
        await asyncio.wait_for(nc.drain(), timeout=2)
    except Exception as ex:
        logger.warning("NATS producer drain failed during reset: %s", ex)
        try:
            await nc.close()
        except Exception:
            pass


def reset_producer() -> None:
    '''
        Drop the cached NATS connection. The next call will recreate it.
    '''
    if _loop is None:
        return
    try:
        _run(_close_producer_async(), timeout=5)
    except Exception as ex:
        logger.warning("NATS producer reset failed: %s", ex)
    logger.warning("NATS producer reset")


async def _publish_async(payload2allocator, timeout: float):
    nc = await _get_producer_async()
    js = nc.jetstream(timeout=timeout)

    message = create_hloallocator_output(payload=payload2allocator)
    protobuf_msg = serialize_to_bytes(message)

    if DEV:
        logger.debug("Allocator output: %d components, %d bytes",
                     len(message.service_component_requirements), len(protobuf_msg))

    return await js.publish(PRODUCER_TOPIC, protobuf_msg, timeout=timeout)


class RetryablePublicationError(errors.ServiceUnavailableError):
    """Downstream publication was not confirmed and the input should be retried."""


def _retryable_publication_error(exc):
    if isinstance(exc, APIError):
        # 10054 is the configurable JetStream stream message-size limit.
        return exc.code in (404, 408, 429, 500, 503) or exc.err_code == 10054
    return isinstance(exc, (OSError, NoStreamResponseError,
                            transport_errors.NoServersError, transport_errors.NoRespondersError,
                            transport_errors.StaleConnectionError, transport_errors.ConnectionClosedError,
                            transport_errors.ConnectionReconnectingError, transport_errors.ConnectionDrainingError,
                            transport_errors.OutboundBufferLimitError))


def produce_message(payload2allocator, timeout: float = 10.0) -> None:
    """
    Produce allocator output to NATS and wait for delivery confirmation.
    """
    try:
        ack = _run(_publish_async(payload2allocator, timeout), timeout + 1)
    except errors.aeriosError:
        raise
    except (NatsError, asyncio.TimeoutError, FutureTimeoutError,
            OSError) as ex:
        reset_producer()
        logger.error("NATS delivery failed: %s", ex)
        if _retryable_publication_error(ex):
            raise RetryablePublicationError(f"NATS publish failed: {ex}") from ex
        raise errors.ServiceUnavailableError(
            f"NATS publish failed: {ex}") from ex
    except Exception as ex:
        reset_producer()
        logger.error("Unexpected NATS failure: %s", ex)
        raise errors.ServiceUnavailableError(
            f"Unexpected NATS publish failure: {ex}") from ex

    logger.info(
        "Message delivered to %s stream %s seq %s",
        PRODUCER_TOPIC,
        ack.stream,
        ack.seq,
    )


def serialize_to_bytes(data_output):
    '''
        Binary serialize a message to be sent to NATS as a protobuf message
    '''
    return data_output.SerializeToString()


def parse_from_bytes(data):
    '''
        Parse a received NATS protobuf message from binary to string
    '''
    feinput = aggregator.HLOFEInput()
    feinput.ParseFromString(data)
    return feinput


if __name__ == "__main__":
    produce_message({'payload_key': 'payload'})
