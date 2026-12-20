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
    Module with all functions to create pydantic objects for aerOS continuum entities
'''
from typing import List
from urllib.parse import urlsplit
from pydantic import ValidationError
from app.clients.cb_client import CBClient
import app.app_models.api.aeros_continuum as aeros_C
from app.services import continuum as c_utils
from app.clients.nats_client import produce_message
from app.utils.log import get_app_logger
from app.config import DEV
from app.utils import errors
from app.services.native_patch import (validate_native_component, validate_update_identity,
                                       validate_update_domain_url, validate_native_metadata,
                                       NativeUpdateMetadataError)

logger = get_app_logger()

cached_organizations = {}
cached_domains = {}
cached_llo = {}
cached_ie = {}


def _check_update_entity(entity, entity_id, entity_type):
    """Reject redirected/missing broker results before UPDATE enrichment."""
    if (not isinstance(entity_id, str) or not entity_id or entity_id == "urn:ngsi-ld:null"
            or not isinstance(entity, dict) or entity.get("id") != entity_id
            or entity.get("type") != entity_type):
        raise errors.InvalidArgumentError(f"Invalid assigned UPDATE {entity_type} identity")


def get_aeros_orginization(entity_id, for_update=False) -> aeros_C.Organization:
    """Get Organization from AEROS"""
    org_py = None if for_update else cached_organizations.get(entity_id, None)
    if not org_py:
        cb_client = CBClient()
        aeros_org_json = cb_client.query_entity(
            entity_id=entity_id, ngsild_params='format=simplified')
        if for_update:
            _check_update_entity(aeros_org_json, entity_id, "Organization")
        if aeros_org_json:
            org_py = aeros_C.Organization(**aeros_org_json)
        else:
            org_py = entity_id
        if not for_update:
            cached_organizations[entity_id] = org_py
    return org_py


def get_aeros_domain(entity_id, for_update=False) -> aeros_C.Domain:
    """Get Domain from AEROS"""
    if for_update and isinstance(entity_id, aeros_C.Domain):
        entity_id = entity_id.id
    domain_py = None if for_update else cached_domains.get(entity_id)
    if not domain_py:
        cb_client = CBClient()
        aeros_domain_json = cb_client.query_entity(
            entity_id=entity_id, ngsild_params='format=simplified')
        if for_update:
            _check_update_entity(aeros_domain_json, entity_id, "Domain")
        domain_py = aeros_C.Domain(**aeros_domain_json)
        if for_update:
            if isinstance(domain_py.owner, list) and domain_py.owner:
                domain_py.owner = get_aeros_orginization(domain_py.owner[0], for_update=True)
        else:
            org_py = get_aeros_orginization(
                domain_py.owner[0])  # FIXME, will there be many Owners ?
            domain_py.owner = org_py
            cached_domains[entity_id] = domain_py
    return domain_py


def get_aeros_llo(entity_id, for_update=False) -> aeros_C.LowLevelOrchestrator:
    """Get LowLevelOrchestrator from AEROS"""
    if for_update and isinstance(entity_id, aeros_C.LowLevelOrchestrator):
        entity_id = entity_id.id
    aeros_llo_py = None if for_update else cached_llo.get(entity_id)
    if not aeros_llo_py:
        cb_client = CBClient()
        aeros_llo_json = cb_client.query_entity(
            entity_id=entity_id, ngsild_params='format=simplified')
        if for_update:
            _check_update_entity(aeros_llo_json, entity_id, "LowLevelOrchestrator")
        aeros_llo_py = aeros_C.LowLevelOrchestrator(**aeros_llo_json)
        domain_py = (get_aeros_domain(aeros_llo_py.domain, for_update=True) if for_update
                     else get_aeros_domain(aeros_llo_py.domain))
        aeros_llo_py.domain = domain_py
        if not for_update:
            cached_llo[entity_id] = aeros_llo_py
    return aeros_llo_py


def get_aeros_ie(entity_id, for_update=False) -> aeros_C.InfrastructureElement:
    """Get infrastructure element from AEROS"""
    if isinstance(entity_id, aeros_C.InfrastructureElement):
        return entity_id  # already resolved

    aeros_ie_py = None if for_update else cached_ie.get(entity_id)
    if not aeros_ie_py:
        cb_client = CBClient()
        aeros_ie_json = cb_client.query_entity(
            entity_id=entity_id, ngsild_params='format=simplified')
        if for_update:
            _check_update_entity(aeros_ie_json, entity_id, "InfrastructureElement")
        aeros_ie_py = aeros_C.InfrastructureElement(**aeros_ie_json)
        domain = (get_aeros_domain(aeros_ie_py.domain, for_update=True) if for_update
                  else get_aeros_domain(aeros_ie_py.domain))
        llo = (get_aeros_llo(aeros_ie_py.lowLevelOrchestrator, for_update=True) if for_update
               else get_aeros_llo(aeros_ie_py.lowLevelOrchestrator))
        aeros_ie_py.domain = domain
        aeros_ie_py.lowLevelOrchestrator = llo
        if not for_update:
            cached_ie[entity_id] = aeros_ie_py
    return aeros_ie_py


def get_aeros_scomponents_ports(ports_id_list) -> List[aeros_C.NetworkPort]:
    """
    Get service component ports from CB
    """
    cb_client = CBClient()
    scomponent_ports_list_py: List[aeros_C.NetworkPort] = []
    if ports_id_list:
        for port_id in ports_id_list:
            port_json = cb_client.query_entity(
                entity_id=port_id, ngsild_params='format=simplified')
            if port_json:
                port_py = aeros_C.NetworkPort(**port_json)
                scomponent_ports_list_py.append(port_py)
    return scomponent_ports_list_py


def get_service_components_requirments(
        scomponent_r_id, resolve_ies=True) -> aeros_C.InfrastructureElementRequirements:
    """
    Get service component requirements from CB, normalize infrastructureElement field,
    and enrich with full InfrastructureElement models.
    """
    cb_client = CBClient()
    scomponent_req_json = cb_client.query_entity(
        entity_id=scomponent_r_id, ngsild_params='format=simplified')

    # Normalize infrastructureElement field (handle both old and new formats)
    if "infrastructureElement" in scomponent_req_json:
        raw_ie = scomponent_req_json["infrastructureElement"]
        if isinstance(raw_ie, dict) and "object" in raw_ie:
            scomponent_req_json["infrastructureElement"] = [raw_ie["object"]]
        elif isinstance(raw_ie, list):
            scomponent_req_json["infrastructureElement"] = [
                ie["object"] if isinstance(ie, dict) and "object" in ie else ie
                for ie in raw_ie
            ]
        elif not resolve_ies and isinstance(raw_ie, str):
            # Simplified NGSI-LD may return a single relationship as a scalar.
            # Keep it explicit even when the target later fails Helm eligibility.
            scomponent_req_json["infrastructureElement"] = [raw_ie]

    # Build Pydantic model from cleaned data
    scomponent_req_py = aeros_C.InfrastructureElementRequirements(
        **scomponent_req_json)

    # The frontend persists automatic placement as a single null relationship.
    # Normalize it even when Helm defers IE resolution for eligibility checks.
    # Other explicit lists must remain explicit, including invalid targets.
    if scomponent_req_py.infrastructureElement == ["urn:ngsi-ld:null"]:
        scomponent_req_py.infrastructureElement = None

    # Enrich infrastructureElement field: resolve strings to models and skip nulls
    if resolve_ies and scomponent_req_py.infrastructureElement:
        enriched_ies = []
        ies = scomponent_req_py.infrastructureElement
        if not isinstance(ies, list):
            ies = [ies]
        for ie in ies:
            if isinstance(ie, aeros_C.InfrastructureElement):
                enriched_ies.append(ie)
            elif isinstance(ie, str) and ie != "urn:ngsi-ld:null":
                resolved = get_aeros_ie(ie)
                if resolved is not None:
                    enriched_ies.append(resolved)

        # Assign enriched list only if valid entries exist
        scomponent_req_py.infrastructureElement = enriched_ies if enriched_ies else None

    return scomponent_req_py


class InvalidParticipants(ValueError):
    """An invalid participant prevents publication of the whole operation."""

    def __init__(self, service, rows, invalid):
        super().__init__(f"Invalid lifecycle data for {service}")
        self.service = service
        self.rows = rows
        self.invalid = invalid


def _participant_ids(service, rows, phase):
    ids = []
    for row in rows:
        if not isinstance(row, dict):
            raise errors.LifecyclePending("Cannot establish component identity")
        if row.get("serviceComponentStatus") != phase:
            continue
        identity = row.get("id")
        prefix = service + ":Component:"
        if (row.get("type") != "ServiceComponent" or row.get("service") != service
                or not isinstance(identity, str) or not identity.startswith(prefix)
                or not identity[len(prefix):] or identity in ids):
            raise errors.LifecyclePending("Cannot establish unique component membership")
        ids.append(identity)
    return ids


def record_invalid_participants(failure):
    status = aeros_C.ServiceComponentStatusEnum
    phase = failure.invalid.get("serviceComponentStatus")
    active = {status.STARTING, status.UPDATING, status.REMOVING}
    if any(not isinstance(row, dict) or not isinstance(row.get("serviceComponentStatus"), str)
           for row in failure.rows):
        raise errors.LifecyclePending("Unclassified component lifecycle state")
    phases = {row["serviceComponentStatus"] for row in failure.rows}
    actions = aeros_C.ServiceActionTypeEnum
    try:
        service = CBClient().query_entity(entity_id=failure.service, ngsild_params="format=simplified")
        _check_update_entity(service, failure.service, "Service")
    except Exception as exc:
        raise errors.LifecyclePending("Cannot establish service lifecycle") from exc
    action = service.get("actionType")
    if phase == status.FAILED and not phases.intersection(active) and action in (actions.FINISHED, actions.DEPLOYED):
        _participant_ids(failure.service, failure.rows, phase)
        return  # A previous delivery persisted the outcome but its ACK was lost.
    allowed = {status.STARTING: (actions.DEPLOYING, actions.FINISHED),
               status.UPDATING: (actions.DEPLOYED,),
               status.REMOVING: (actions.DESTROYING, actions.DEPLOYED)}
    if phases.intersection(active) != {phase} or action not in allowed.get(phase, ()):
        raise errors.LifecyclePending("Cannot safely identify one lifecycle operation")
    ids = _participant_ids(failure.service, failure.rows, phase)
    # Keep the invalid participant actionable until all other required writes
    # succeed. Redelivery then finds the same failure instead of publishing a subset.
    anchor = failure.invalid["id"]
    ids.remove(anchor)
    try:
        for identity in ids:
            c_utils.set_service_component_status(identity, status.FAILED)
        if phase != status.UPDATING:
            action = (aeros_C.ServiceActionTypeEnum.FINISHED if phase == status.STARTING
                      else aeros_C.ServiceActionTypeEnum.DEPLOYED)
            c_utils.set_service_action_type(failure.service, action)
        c_utils.set_service_component_status(anchor, status.FAILED)
    except Exception as exc:
        raise errors.LifecyclePending(f"Failure writes incomplete for {failure.service}") from exc


def _model_participants(service, rows):
    models = []
    inactive_error = None
    status = aeros_C.ServiceComponentStatusEnum
    for row in rows:
        if not isinstance(row, dict):
            raise errors.LifecyclePending("Missing component identity")
        try:
            if row.get("serviceComponentStatus") == aeros_C.ServiceComponentStatusEnum.REMOVING:
                _participant_ids(service, [row], aeros_C.ServiceComponentStatusEnum.REMOVING)
                # DELETE routes by identity and existing assignment. These two
                # required CREATE fields are never used to place a removal.
                row = dict(row)
                for key in ("containerImage", "infrastructureElementRequirements"):
                    if row.get(key) is None:
                        row[key] = ""
            model = aeros_C.ServiceComponent(**row)
        except ValidationError as exc:
            phase = row.get("serviceComponentStatus")
            if phase not in (status.STARTING, status.UPDATING, status.REMOVING):
                # Query order can change on redelivery after a partial rollback.
                # Prefer the invalid still-active target over a previously failed peer.
                inactive_error = (row, exc)
                continue
            if phase != status.REMOVING:
                raise InvalidParticipants(service, rows, row) from exc
            # Ignore invalid CREATE-only attributes, never invalid routing data.
            route = {key: row[key] for key in ("id", "type", "service", "serviceComponentStatus",
                     "containerType", "infrastructureElement") if key in row}
            try:
                model = aeros_C.ServiceComponent(**route, containerImage="", infrastructureElementRequirements="")
            except ValidationError as route_error:
                raise InvalidParticipants(service, rows, row) from route_error
        models.append(model)
    if inactive_error:
        row, cause = inactive_error
        raise InvalidParticipants(service, rows, row) from cause
    return models


def get_service_components(entity_id) -> List[aeros_C.ServiceComponent]:
    """
    Get service components from CB
    """
    cb_client = CBClient()

    try:
        service_components_list_json = cb_client.query_entities(
            f'format=simplified&type=ServiceComponent&q=service=="{entity_id}"')
    except errors.aeriosError as exc:
        raise errors.LifecyclePending("Cannot establish participants from Orion-LD") from exc
    if not isinstance(service_components_list_json, list) or not service_components_list_json:
        raise errors.LifecyclePending("Unexpected service component query result")
    updates = [item for item in service_components_list_json if isinstance(item, dict)
               and item.get("serviceComponentStatus") == aeros_C.ServiceComponentStatusEnum.UPDATING]
    if updates:
        update_ids = _participant_ids(entity_id, updates, aeros_C.ServiceComponentStatusEnum.UPDATING)
        for item in updates:
            if item.get("containerType") in (None, "", "Docker"):
                try:
                    validate_native_metadata(item)
                except ValueError as exc:
                    update_ids.remove(item["id"])
                    update_ids.append(item["id"])
                    raise NativeUpdateMetadataError(str(exc), update_ids) from exc
        # The update path resolves the existing assignments after model validation.
        return _model_participants(entity_id, updates)

    removals = [item for item in service_components_list_json if isinstance(item, dict)
                and item.get("serviceComponentStatus") == aeros_C.ServiceComponentStatusEnum.REMOVING]
    if removals:
        if any(isinstance(item, dict) and item.get("serviceComponentStatus") == aeros_C.ServiceComponentStatusEnum.STARTING
               for item in service_components_list_json):
            raise errors.LifecyclePending("Mixed creation and removal intent")
        service_components_list_json = removals
    service_components_py = _model_participants(entity_id, service_components_list_json)
    for scomponent in service_components_py:
        # When removing we need to have the IE where component is allocated
        if scomponent.serviceComponentStatus == aeros_C.ServiceComponentStatusEnum.REMOVING:
            try:
                assignment = scomponent.infrastructureElement
                ie = get_aeros_ie(assignment, for_update=True) if assignment else None
                if (scomponent.containerType not in (None, "", "Docker", "HelmChart")
                        or not ie or not ie.hostname or not isinstance(ie.domain, aeros_C.Domain)
                        or not isinstance(ie.lowLevelOrchestrator, aeros_C.LowLevelOrchestrator)
                        or ie.containerTechnology not in ("Docker", "Kubernetes")
                        or (scomponent.containerType == "HelmChart" and ie.containerTechnology != "Kubernetes")
                        or any(ref in ("", "urn:ngsi-ld:null") for ref in
                               (ie.id, ie.domain.id, ie.lowLevelOrchestrator.id))
                        or not isinstance(ie.lowLevelOrchestrator.domain, aeros_C.Domain)
                        or ie.lowLevelOrchestrator.domain.id != ie.domain.id):
                    raise ValueError("Incomplete removal route")
                validate_update_domain_url(ie.domain.publicUrl)
                scomponent.infrastructureElement = ie
            except errors.ServiceUnavailableError as exc:
                raise errors.LifecyclePending("Removal route lookup unavailable") from exc
            except (ValueError, KeyError, TypeError, errors.aeriosError) as exc:
                row = next(item for item in service_components_list_json if item["id"] == scomponent.id)
                raise InvalidParticipants(entity_id, service_components_list_json, row) from exc
        elif scomponent.serviceComponentStatus in [
                aeros_C.ServiceComponentStatusEnum.OVERLOAD,
                aeros_C.ServiceComponentStatusEnum.MIGRATING
        ]:
            # make ie id string to IE object
            scomponent.infrastructureElement = get_aeros_ie(
                scomponent.infrastructureElement)

        # Somethings are only needed when allocating
        if scomponent.serviceComponentStatus in [
                aeros_C.ServiceComponentStatusEnum.STARTING,
                aeros_C.ServiceComponentStatusEnum.FAILED,
                aeros_C.ServiceComponentStatusEnum.OVERLOAD
        ]:
            network_ports = get_aeros_scomponents_ports(
                scomponent.networkPorts)
            scomponent.networkPorts = network_ports
            ie_requirements = get_service_components_requirments(
                scomponent_r_id=scomponent.infrastructureElementRequirements,
                resolve_ies=not (scomponent.containerType == "HelmChart" and
                                scomponent.serviceComponentStatus == aeros_C.ServiceComponentStatusEnum.STARTING))
            scomponent.infrastructureElementRequirements = ie_requirements

    return service_components_py


def is_helm_candidate(ie: aeros_C.InfrastructureElement) -> bool:
    """Helm uses a Kubernetes IE to identify a routable destination domain."""
    if not isinstance(ie, aeros_C.InfrastructureElement) or ie.containerTechnology != "Kubernetes":
        return False
    domain = ie.domain
    llo = ie.lowLevelOrchestrator
    if not isinstance(domain, aeros_C.Domain) or not isinstance(llo, aeros_C.LowLevelOrchestrator):
        return False
    llo_domain_id = llo.domain.id if isinstance(llo.domain, aeros_C.Domain) else llo.domain
    try:
        url = urlsplit(domain.publicUrl)
    except ValueError:
        return False
    return bool(ie.id and ie.hostname and domain.id and llo.id and
                llo_domain_id == domain.id and url.scheme in ("http", "https") and url.netloc)


def get_helm_candidate(ie):
    """Resolve candidate metadata, treating missing routing data as ineligible."""
    try:
        resolved = get_aeros_ie(ie)
    except (ValidationError, TypeError, KeyError, IndexError, errors.ResourceNotFoundError):
        logger.warning("Helm candidate %s has incomplete IE/domain metadata", ie)
        return None
    return resolved if is_helm_candidate(resolved) else None


def create_service_component_requirement(
    scomponent_py: aeros_C.ServiceComponent
) -> aeros_C.ServiceComponentRequirement:
    """
    Create pydantic modeled Service Component Requirment
    This object holds Service component object and a list of candidate IEs objects
    All objects integrated corresponf to aerOS continuum objects.
    Objects represent ngsi-ld relationships as reltaed models inclusion.
    """
    service_component_definition = scomponent_py
    if DEV:
        logger.info("######### %s", service_component_definition)
    infrastructure_element_candidates: List[aeros_C.InfrastructureElement] = []
    helm_placement = (scomponent_py.containerType == "HelmChart" and
                      scomponent_py.serviceComponentStatus == aeros_C.ServiceComponentStatusEnum.STARTING)
    if scomponent_py.serviceComponentStatus == aeros_C.ServiceComponentStatusEnum.UPDATING:
        try:
            validate_update_identity(scomponent_py)
        except ValueError:
            logger.exception("Invalid persisted identity for update %s", scomponent_py.id)
            return None
        if scomponent_py.containerType not in (None, "", "Docker", "HelmChart"):
            logger.warning("Unsupported stored workload type for update %s", scomponent_py.id)
            return None
        if scomponent_py.containerType != "HelmChart":
            try:
                validate_native_component(scomponent_py)
            except ValueError:
                logger.exception("Invalid native update metadata for %s", scomponent_py.id)
                return None
        assignment = scomponent_py.infrastructureElement
        assigned_id = assignment.id if isinstance(assignment, aeros_C.InfrastructureElement) else assignment
        if not assigned_id or assigned_id == "urn:ngsi-ld:null":
            logger.warning("Updating component %s has no current assignment", scomponent_py.id)
            return None
        try:
            assigned_ie = get_aeros_ie(assignment, for_update=True)
        except (ValidationError, TypeError, KeyError, IndexError, errors.aeriosError):
            logger.exception("Unable to resolve current assignment for update %s", scomponent_py.id)
            return None
        if (not isinstance(assigned_ie, aeros_C.InfrastructureElement)
                or assigned_ie.type != "InfrastructureElement"
                or assigned_ie.id != assigned_id or not assigned_ie.hostname
                or not isinstance(assigned_ie.domain, aeros_C.Domain)
                or not isinstance(assigned_ie.lowLevelOrchestrator, aeros_C.LowLevelOrchestrator)):
            logger.warning("Updating component %s has incomplete assignment metadata", scomponent_py.id)
            return None
        if (assigned_ie.containerTechnology not in ("Docker", "Kubernetes")
                or (scomponent_py.containerType == "HelmChart"
                    and assigned_ie.containerTechnology != "Kubernetes")):
            logger.warning("Workload and assigned backend do not support update %s", scomponent_py.id)
            return None
        domain = assigned_ie.domain
        llo = assigned_ie.lowLevelOrchestrator
        llo_domain_id = llo.domain.id if isinstance(llo.domain, aeros_C.Domain) else llo.domain
        try:
            validate_update_domain_url(domain.publicUrl)
        except ValueError:
            return None
        if (not domain.id or domain.id == "urn:ngsi-ld:null"
                or not llo.id or llo.id == "urn:ngsi-ld:null"
                or llo_domain_id != domain.id):
            logger.warning("Updating component %s has invalid domain/LLO routing", scomponent_py.id)
            return None
        try:
            if scomponent_py.networkPorts and all(
                    isinstance(port, aeros_C.NetworkPort) for port in scomponent_py.networkPorts):
                ports = scomponent_py.networkPorts
            else:
                ports = (get_aeros_scomponents_ports(scomponent_py.networkPorts)
                         if scomponent_py.networkPorts else [])
            if scomponent_py.networkPorts and len(ports) != len(scomponent_py.networkPorts):
                logger.warning("Updating component %s has unresolved port metadata", scomponent_py.id)
                return None
        except (ValidationError, TypeError, KeyError, IndexError, errors.aeriosError):
            logger.exception("Unable to resolve update ports for %s", scomponent_py.id)
            return None
        service_component_definition.infrastructureElement = assigned_ie
        service_component_definition.networkPorts = ports
        # No initial-placement filtering, discovery or candidate selection on updates.
    elif scomponent_py.serviceComponentStatus == aeros_C.ServiceComponentStatusEnum.REMOVING:
        # No candidate elements. means we are removing service component
        if DEV:
            logger.info("##### in REMOVING")
        # pass
    # Check for IE candiddates when starting or when having failed or when overload status
    elif scomponent_py.serviceComponentStatus in [
            aeros_C.ServiceComponentStatusEnum.STARTING,
            aeros_C.ServiceComponentStatusEnum.FAILED,
            aeros_C.ServiceComponentStatusEnum.OVERLOAD
    ]:
        if DEV:
            logger.info("##### in DEPLOYIN OR FAILED")
        # Starting allocation
        # IF Case: pre-selected IEs
        ie_list_preselected = scomponent_py.infrastructureElementRequirements.infrastructureElement
        if (scomponent_py.serviceComponentStatus
                == aeros_C.ServiceComponentStatusEnum.STARTING
                and isinstance(ie_list_preselected, list)
                and len(ie_list_preselected) > 0):
            # ie_list = scomponent_py.infrastructureElementRequirements.infrastructureElement
            if all(
                    isinstance(ie, str) and ie != "urn:ngsi-ld:null"
                    or isinstance(ie, aeros_C.InfrastructureElement)
                    for ie in ie_list_preselected):
                for ie in ie_list_preselected:
                    if helm_placement:
                        candidate = get_helm_candidate(ie)
                        if candidate is not None:
                            infrastructure_element_candidates.append(candidate)
                    elif isinstance(ie, aeros_C.InfrastructureElement):
                        infrastructure_element_candidates.append(ie)
                    elif isinstance(ie, str):
                        infrastructure_element_candidates.append(
                            get_aeros_ie(ie))
        # Else Case: query for matching IEs.We have requirements, either when starting or relocating or retrying failed
        else:
            q = "format=simplified&type=InfrastructureElement"
            contstraints = 'infrastructureElementStatus=="urn:ngsi-ld:InfrastructureElementStatus:Ready"'
            if scomponent_py.infrastructureElementRequirements.requiredCpuUsage:
                rcpu = scomponent_py.infrastructureElementRequirements.requiredCpuUsage
                contstraints += f"%26currentCpuUsage<{rcpu}"
            if scomponent_py.infrastructureElementRequirements.requiredRam:
                rram = scomponent_py.infrastructureElementRequirements.requiredRam
                contstraints += f"%26availableRam>{rram}"
            if scomponent_py.infrastructureElementRequirements.cpuArchitecture:
                rcpuarch = scomponent_py.infrastructureElementRequirements.cpuArchitecture  #"urn:ngsi-ld:CpuArchitecture:x64"
                contstraints += f'%26cpuArchitecture=="{rcpuarch}"'
            if scomponent_py.infrastructureElementRequirements.realTimeCapable:
                rtcap = scomponent_py.infrastructureElementRequirements.realTimeCapable
                if rtcap:
                    rcap_for_query = 'true'
                else:
                    rcap_for_query = 'false'
                contstraints += f'%26realTimeCapable=={rcap_for_query}'
            if scomponent_py.infrastructureElementRequirements.energyEfficiencyRatio:
                rnrgyratio = scomponent_py.infrastructureElementRequirements.energyEfficiencyRatio
                contstraints += f"%26energyEfficiencyRatio>={rnrgyratio}"
            # FIXME: Check continnum green ration field
            # if scomponent_py.infrastructureElementRequirements.greenEnergyRatio:
            #     greenratio = scomponent_py.infrastructureElementRequirements.greenEnergyRatio
            #     # contstraints += f"%26energyEfficiencyRatio>{greenratio}"
            if scomponent_py.infrastructureElementRequirements.domainId:
                domain_id = scomponent_py.infrastructureElementRequirements.domainId  #"urn:ngsi-ld:CpuArchitecture:x64"
                contstraints += f'%26domain=="{domain_id}"'
            if scomponent_py.infrastructureElementRequirements.area:
                rarea = scomponent_py.infrastructureElementRequirements.area
                # some mysterious query is needed here, ... leave it for later
            if contstraints:
                # add constraints query string, (but remove first %26 occurance)
                q += f'&q={contstraints}'
            logger.info("Querying for IE candidates: with query string: %s", q)
            cb_client = CBClient()
            ie_list_json: List[
                aeros_C.InfrastructureElement] = cb_client.query_entities(
                    ngsild_params=q)
            # We did not find IE candidates
            if not ie_list_json:
                return None
            # We found
            for ie in ie_list_json:
                if helm_placement:
                    candidate = get_helm_candidate(ie['id'])
                    if candidate is not None:
                        infrastructure_element_candidates.append(candidate)
                else:
                    infrastructure_element_candidates.append(get_aeros_ie(ie['id']))

    if helm_placement and not infrastructure_element_candidates:
        logger.warning("No Kubernetes IE with domain routing is available for Helm component %s", scomponent_py.id)
        return None

    r = aeros_C.ServiceComponentRequirement(
        service_component_definition=service_component_definition,
        infrastructure_element_candidates=infrastructure_element_candidates)
    return r


def create_hlo_allocator_py(service_id) -> aeros_C.HLOAllocatorOutput:
    """
    Create pydantic modeled output for Allocator
    All objects integrated correspond to aerOS continuum objects.
    Objects represent ngsi-ld relationships as related models inclusion.
    """
    succeed = True
    updating_components = []
    invalid_update_ids = None
    try:
        scomponents_py = get_service_components(entity_id=service_id)
        updating_components = [component for component in scomponents_py
                               if component.serviceComponentStatus == aeros_C.ServiceComponentStatusEnum.UPDATING]
        service_component_requirements: List[
            aeros_C.ServiceComponentRequirement] = []
        for scomponent_py in scomponents_py:
            if updating_components and scomponent_py.serviceComponentStatus != aeros_C.ServiceComponentStatusEnum.UPDATING:
                # A service-ID update event applies only to its UPDATING targets.
                # Omitted components retain their statuses and existing allocation.
                continue
            if updating_components:
                try:
                    validate_update_identity(scomponent_py, service_id)
                except ValueError:
                    logger.exception("Update component does not belong to requested Service %s", service_id)
                    succeed = False
                    continue
            item = create_service_component_requirement(scomponent_py=scomponent_py)
            # Failed to create Service Component Requirments (find IE candidates)
            if not item:
                item_succeed = False
            else:
                service_component_requirements.append(item)
                item_succeed = True
            succeed &= item_succeed
    except NativeUpdateMetadataError as exc:
        succeed = False
        invalid_update_ids = exc.component_ids
        logger.exception("Invalid retained native metadata for requested update")
    except TypeError:
        succeed = False
        logger.exception("Error buildng aerOS continuum  pydantic entities")

    if not succeed:
        if updating_components or invalid_update_ids is not None:
            logger.info("Setting only requested update components to failed state")
            update_ids = (invalid_update_ids if invalid_update_ids is not None
                          else [component.id for component in updating_components])
            for component_id in update_ids:
                try:
                    c_utils.set_service_component_status(
                        scomponent_id=component_id,
                        scomponent_status=aeros_C.ServiceComponentStatusEnum.FAILED)
                except Exception as exc:
                    raise errors.LifecyclePending("Update failure write incomplete") from exc
        else:
            logger.info("Setting to failed state service components")
            c_utils.set_service_failed(service_id=service_id)
        return None
    return service_component_requirements


def create_scomponent_for_reorchestration(
        scomponent_id: str) -> aeros_C.HLOAllocatorOutput:
    '''
    Create pydantic modeled output for Allocator
    :param scomponent_id: id of the service component that needs re-orchestration
    :return: Service Component Requirments pydantic object
    '''
    # Runs as background task
    succeed = True
    cb_client = CBClient()

    service_component_requirements: List[
        aeros_C.ServiceComponentRequirement] = []

    try:
        service_component_json = cb_client.query_entity(
            entity_id=scomponent_id, ngsild_params='format=simplified')
        # logger.info(service_component_json)
        scomponent_py = aeros_C.ServiceComponent(**service_component_json)
        # print(scomponent_py)
        # We need current IE hosting the service component, to move it later to old IE
        scomponent_py.infrastructureElement = get_aeros_ie(
            scomponent_py.infrastructureElement)

        # Check service component is not in overload already
        if scomponent_py:
            if scomponent_py.serviceComponentStatus in [
                    aeros_C.ServiceComponentStatusEnum.OVERLOAD
            ]:
                logger.info(
                    "We are already reallocating this component. Stopping here!"
                )
                succeed = False
                return
            else:
                network_ports = get_aeros_scomponents_ports(
                    scomponent_py.networkPorts)
                scomponent_py.networkPorts = network_ports
                ie_requirements = get_service_components_requirments(
                    scomponent_r_id=scomponent_py.
                    infrastructureElementRequirements)
                scomponent_py.infrastructureElementRequirements = ie_requirements
                # Check if we found candidate IE or not.
                # FIXME: It is supposed that already hosting IE is NOT chosen in list of candidate IE as some constraint should fail
                # But for now are we sure about it? i.e. will the IE "currentCpuUsage" be updated in CB with a value of e.g. 80-90?
                # If not we must take care to manually "remove" current IE if selected ...
                scomponent_py.serviceComponentStatus = aeros_C.ServiceComponentStatusEnum.OVERLOAD
                item = create_service_component_requirement(
                    scomponent_py=scomponent_py)
                if not item:
                    item_succeed = False
                else:
                    service_component_requirements.append(item)
                    item_succeed = True
                succeed &= item_succeed
        else:
            logger.info("Sad but true, did not find service component: %s",
                        scomponent_id)
            succeed = False
    except TypeError:
        succeed = False
        logger.exception("Error buildng aerOS continuum  pydantic entities")

    # FIXME: Validate with Rafa the process of not finding capable IE candidates
    # SHould we mark status as fail? and stop
    # For our demo case, i do not think we will have such a problem
    if not succeed:
        c_utils.set_service_component_status(
            scomponent_id=scomponent_py.id,
            scomponent_status=aeros_C.ServiceComponentStatusEnum.FAILED)
        logger.info("Setting to failed state service component: %s",
                    scomponent_py.id)
        return None

    c_utils.set_service_component_status(
        scomponent_id=scomponent_py.id,
        scomponent_status=aeros_C.ServiceComponentStatusEnum.OVERLOAD)
    logger.info("Setting to overload state service component: %s",
                scomponent_py.id)

    if DEV:
        logger.info(service_component_requirements)
    # return service_component_requirements

    produce_message(service_component_requirements)
