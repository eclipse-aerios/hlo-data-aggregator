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
  Class docstring
'''
import asyncio
import threading
from contextlib import asynccontextmanager
from fastapi import APIRouter, BackgroundTasks
from app.loop import run
from app.utils.log import get_app_logger
from app.app_models.api.ie_alert_ep_models import IEAlert
from app.services import ngsild

logger = get_app_logger()


@asynccontextmanager
async def nats_loop(app):
    '''
    New thread for the NATS consumer
    '''
    thread = threading.Thread(target=lambda: asyncio.run(run()), args=())
    thread.daemon = True  # Optional: makes the thread terminate when the main process does
    thread.start()
    yield


router = APIRouter(lifespan=nats_loop)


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

    # translate to protobuf and publish to JetStream
    # produce_message(hlo_allocator_output_py)

    return {"status": "service component alert handling started, please check service component status for further information"}
