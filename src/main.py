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
    HLO Data Aggregator
    a) Receive NATS message ('fe2data' subject) from HLO_FE_EP, according to protobuf 'message HLOFEInput' 
    b) Query CB for Service data
    c) Format query with minimum IE requirements for CB
    d) Query CB for candidate IEs
    e) Create message for HLO_Allocator, according to protobuf 'message HLOAllocatorOutput'
    f) Produce message to NATS ('data2allocator' subject) to HLO_Allocator

    For developing use the following to access the NATS server (VPN is required first)
    kubectl port-forward -n nats svc/nats 4222:4222

'''
from app import app
from app.utils.log import get_app_logger


logger = get_app_logger()
logger.info('** IE Resource Alert EP started **')
logger.info("test with flux")




if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8081)
