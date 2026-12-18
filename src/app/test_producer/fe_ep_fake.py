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
    For emulating HLO-FE-EP communication
    Send protobuf message with service id
    Use it as python module
    $ python3 -m  app.test_producer.fe_ep_fake
'''
import asyncio

import nats
from nats.js.api import RetentionPolicy, StorageType, StreamConfig
from nats.js.errors import NotFoundError

from app.clients.nats_client import create_fake_feinput, serialize_to_bytes
from app.config import CONSUMER_TOPIC, STREAM_NAME, STREAM_SUBJECTS, \
    consumer_config
from app.utils.log import get_app_logger


logger = get_app_logger()


async def _ensure_stream(js) -> None:
    try:
        await js.stream_info(STREAM_NAME)
    except NotFoundError:
        await js.add_stream(
            StreamConfig(
                name=STREAM_NAME,
                subjects=list(STREAM_SUBJECTS),
                retention=RetentionPolicy.WORK_QUEUE,
                storage=StorageType.FILE,
            ))


async def _publish() -> None:
    '''
    Deliver message to NATS JetStream
    '''
    nc = await nats.connect(servers=consumer_config['bootstrap.servers'])
    try:
        js = nc.jetstream()
        await _ensure_stream(js)

        # According to protobuf service data model, and (binary) serialize it
        protobuf_msg = serialize_to_bytes(create_fake_feinput())

        ack = await js.publish(CONSUMER_TOPIC, protobuf_msg, timeout=5)
        logger.info("Message delivered to %s stream %s seq %s",
                    CONSUMER_TOPIC, ack.stream, ack.seq)
    finally:
        await nc.drain()


def produce_message():
    '''
    Deliver message to NATS (sync wrapper for the CLI entrypoint below)
    '''
    try:
        asyncio.run(_publish())
    except Exception as ex:
        logger.error('NATS Error: %s', ex)


if __name__ == "__main__":
    produce_message()
