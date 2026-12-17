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
  Class docstring
'''
import asyncio
import threading
from fastapi import APIRouter, BackgroundTasks
from app.loop import run
from app.utils.log import get_app_logger
from app.app_models.api.ie_alert_ep_models import IEAlert
from app.services import ngsild

logger = get_app_logger()


async def nats_loop():
    '''
    New thread for the NATS consumer
    '''
    thread = threading.Thread(target=lambda: asyncio.run(run()), args=())
    thread.daemon = True  # Optional: makes the thread terminate when the main process does
    thread.start()


router = APIRouter(on_startup=[nats_loop])


@router.post("/ie-alert",
             responses={
                 200: {
                     "description": "service component alert handling started"
                 },
                 422: {
                     "description": "invalid input"
                 },
             })
async def ie_alert(background_tasks: BackgroundTasks, alert: IEAlert):
    '''
    Reecieve IE rosource alert
    :param alert: Object with triggering events details.
    :return: Response message and status code.
    '''
    logger.info('ServiceComponent id: %s', alert.serviceComponentId)
    logger.info('Triger Event: %s', alert.event)

    # Get pydantic modeled output for allocator
    background_tasks.add_task(ngsild.create_scomponent_for_reorchestration,
                              alert.serviceComponentId)
    
    # All this commented out as moved to background task
    # As it is a long process and all status update goes through Orion with s.component status
    # try:
    #     hlo_allocator_output_py = ngsild.create_scomponent_for_reorchestration(
    #         alert.serviceComponentId)
    #     # logger.info(hlo_allocator_output_py)
    # except Exception as ex:
    #     logger.error(traceback.format_exc())
    #     raise HTTPException(status_code=500) from ex

    # if not hlo_allocator_output_py:
    #     raise HTTPException(
    #         status_code=404,
    #         detail=
    #         f"Sorry to say but Service Component {alert.serviceComponentId} will not leave IE"
    #     )

    # translate to protobuf and send to kafka topic
    # produce_message(hlo_allocator_output_py)

    return {"status": "service component alert handling started, please check service component status for further information"}
