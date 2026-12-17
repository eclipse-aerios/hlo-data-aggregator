# Copyright 2024 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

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
