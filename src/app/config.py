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
    Docstring
'''
import os

# Set DEV to False when building production container images
DEV = False
if DEV:
    # API_URL = 'https://ncsrd-mvp-domain.aeros-project.eu'
    # API_PORT = '443'
    # URL_VERSION = ''
    # Orion-LD configuration
    API_URL = 'http://10.220.2.101'  # <=== node IP for node port
    API_PORT = '31026' # <== exposed node port
    URL_VERSION = 'ngsi-ld/v1/'
    CONSUMER_TOPIC = 'fe2data_dev'
    PRODUCER_TOPIC = 'data2allocator_dev'
    K8S_SHIM_URL = 'http://localhost'
    K8S_SHIM_PORT = '5000'
else:
    API_URL = os.environ.get('API_URL')
    API_PORT = os.environ.get('API_PORT')
    URL_VERSION = 'ngsi-ld/v1/'
    CONSUMER_TOPIC = os.environ.get('CONSUMER_TOPIC')
    PRODUCER_TOPIC = os.environ.get('PRODUCER_TOPIC')
    K8S_SHIM_URL = os.environ.get('K8S_SHIM_URL')
    K8S_SHIM_PORT = os.environ.get('K8S_SHIM_PORT')

TOKEN_URL = f"{K8S_SHIM_URL}:{K8S_SHIM_PORT}/token"

PARENT_PATH = os.path.dirname(__file__)
LOG_PATH = PARENT_PATH + '/log/data-aggergator.log'

# NATS JetStream configuration.
# BOOTSTRAP_SERVERS keeps its name but now holds the NATS URL(s).
# CONSUMER_TOPIC / PRODUCER_TOPIC are used verbatim as JetStream subjects.
STREAM_NAME = os.environ.get('STREAM_NAME', 'HLO')
STREAM_SUBJECTS = os.environ.get(
    'STREAM_SUBJECTS', 'fe2data,data2allocator,allocator2deployment').split(
        ',')

consumer_config = {
    'bootstrap.servers':
    os.environ.get('BOOTSTRAP_SERVERS',
                   'nats://nats.nats.svc.cluster.local:4222'),
    'client.id':
    'python-consumer-dev',
    'connect.timeout':
    5,  # Seconds to wait for the initial connection
    'max.reconnect.attempts':
    5,  # Reconnects before the client gives up and _consume_forever retries
}

producer_config = {
    'bootstrap.servers':
    os.environ.get('BOOTSTRAP_SERVERS',
                   'nats://nats.nats.svc.cluster.local:4222'),
    'client.id':
    'python-producer-dev',
    'connect.timeout':
    5,  # Seconds to wait for the initial connection
    'max.reconnect.attempts':
    5,  # Reconnects before the client gives up and the producer is reset
}
