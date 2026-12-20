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
    Component runtime Control
    Subscribe to NATS and wait for events from HLO_FE_EP....
'''
import asyncio

import nats
from nats.errors import TimeoutError as NatsTimeoutError
from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy, \
    RetentionPolicy, StorageType, StreamConfig
from nats.js.errors import NotFoundError

from app import config
from app.utils.log import get_app_logger
import app.services.ngsild as ngsild
from app.clients.nats_client import RetryablePublicationError, parse_from_bytes, produce_message
from app.utils import errors
from app.services.continuum import set_service_failed

logger = get_app_logger()


async def run() -> None:
    '''
    Staying on a loop and awaiting NATS messages
    Messages should be binary formated and modeled according to protobuf models in gitlab:
    https://gitlab.aeros-project.eu/wp3/t3.3/specs
    '''
    logger.info("**Data aggregator service started**")
    logger.info("Development mode: %s", config.DEV)
    logger.info("CB URL: %s", config.API_URL)
    logger.info("CB PORT: %s", config.API_PORT)
    logger.info("CONSUMER_TOPIC: %s", config.CONSUMER_TOPIC)
    logger.info("PRODUCER_TOPIC: %s", config.PRODUCER_TOPIC)
    logger.info("TOKEN_URL: %s", config.TOKEN_URL)

    while True:
        try:
            await _consume_forever()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception(
                "NATS consumer loop crashed; restarting consumer")
            await asyncio.sleep(1)


async def _ensure_stream(js) -> None:
    '''
    Make sure the stream exists and covers CONSUMER_TOPIC (idempotent).
    '''
    subjects = list(config.STREAM_SUBJECTS)
    if config.CONSUMER_TOPIC and config.CONSUMER_TOPIC not in subjects:
        subjects.append(config.CONSUMER_TOPIC)

    try:
        info = await js.stream_info(config.STREAM_NAME)
    except NotFoundError:
        await js.add_stream(
            StreamConfig(
                name=config.STREAM_NAME,
                subjects=subjects,
                retention=RetentionPolicy.WORK_QUEUE,
                storage=StorageType.FILE,
            ))
        logger.info("NATS stream %s created with subjects %s",
                    config.STREAM_NAME, subjects)
        return

    existing = list(info.config.subjects or [])
    if config.CONSUMER_TOPIC and config.CONSUMER_TOPIC not in existing:
        info.config.subjects = existing + [config.CONSUMER_TOPIC]
        await js.update_stream(info.config)
        logger.info("NATS stream %s updated to include subject %s",
                    config.STREAM_NAME, config.CONSUMER_TOPIC)


async def _on_error(ex: Exception) -> None:
    logger.error("NATS client error: %s", ex)


async def _on_disconnected() -> None:
    logger.warning("NATS client disconnected")


async def _on_reconnected() -> None:
    logger.info("NATS client reconnected")


async def _consume_forever() -> None:
    nc = await nats.connect(
        servers=config.consumer_config['bootstrap.servers'],
        name=config.consumer_config['client.id'],
        connect_timeout=config.consumer_config['connect.timeout'],
        max_reconnect_attempts=config.consumer_config['max.reconnect.attempts'],
        error_cb=_on_error,
        disconnected_cb=_on_disconnected,
        reconnected_cb=_on_reconnected,
    )
    try:
        js = nc.jetstream()
        await _ensure_stream(js)

        # NATS JetStream durable consumers are scoped to the stream, not
        # the subject, unlike Kafka's group.id (which is scoped per topic).
        # Derive the durable name from the subject itself so each service's
        # consumer on the shared HLO stream stays independent, with no
        # separate GROUP_ID knob needed.
        durable = f"{config.CONSUMER_TOPIC}-consumer"

        sub = await js.pull_subscribe(
            config.CONSUMER_TOPIC,
            durable=durable,
            stream=config.STREAM_NAME,
            config=ConsumerConfig(deliver_policy=DeliverPolicy.ALL,
                                  ack_policy=AckPolicy.EXPLICIT),
        )
        logger.info(
            "NATS consumer started and subscribed to subject %s",
            config.CONSUMER_TOPIC,
        )

        while True:
            try:
                msgs = await sub.fetch(1, timeout=1)
            except NatsTimeoutError:
                continue

            for msg in msgs:
                await _process_message(msg)
    finally:
        logger.info("Closing NATS consumer")
        await nc.drain()


async def _process_message(msg) -> None:
    try:
        await _process_message_impl(msg)
    except (RetryablePublicationError, errors.LifecyclePending):
        raise  # Leave delivery pending for the existing consumer restart loop.
    except Exception:
        logger.exception(
            "Unexpected uncaught failure while processing NATS message")
        await msg.ack()


async def _process_message_impl(msg) -> None:
    event_data = msg.data
    logger.info("Message received: %s", event_data)

    if not event_data:
        logger.warning("Received empty message on NATS subject, skipping")
        await msg.ack()
        return

    protbuf_msg = parse_from_bytes(event_data)
    logger.info("Deserialize input from NATS: %s", protbuf_msg)

    service_id = protbuf_msg.service.id
    if not service_id.strip():
        logger.warning("Missing Service ID on NATS subject, skipping")
        await msg.ack()
        return

    try:
        hlo_allocator_output_py = ngsild.create_hlo_allocator_py(service_id)
    except ngsild.InvalidParticipants as failure:
        ngsild.record_invalid_participants(failure)
        await msg.ack()
        return
    except errors.aeriosError as ex:
        await fail_service_and_commit(
            msg,
            service_id,
            "Failed to build allocator payload",
            ex,
        )
        return

    if not hlo_allocator_output_py:
        logger.warning(
            "No allocator output produced for service %s; committing message",
            service_id,
        )
        await msg.ack()
        return

    produce_message(hlo_allocator_output_py)

    await msg.ack()


async def fail_service_and_commit(
    msg,
    service_id: str,
    message: str,
    exc: Exception | None = None,
) -> None:
    '''
    a single rollback exit helper to mark the service as failed in CB and ack the message,
        to avoid reprocessing of messages that cause exceptions
    '''
    if exc is not None:
        logger.error("%s for service %s: %s", message, service_id, exc)
    else:
        logger.error("%s for service %s", message, service_id)

    try:
        set_service_failed(service_id)
    except Exception as rollback_ex:
        logger.exception(
            "Failed to mark service %s as FAILED during rollback: %s",
            service_id,
            rollback_ex,
        )

        raise errors.LifecyclePending("Service rollback incomplete") from rollback_ex
    await msg.ack()
