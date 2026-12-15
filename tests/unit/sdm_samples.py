"""Key-values samples per SDM model, built as design section 7.1 maps the sources (participant org-a).

VALID[type] is one valid entity; INVALID[type] are full entities that differ from the valid one
only in the faulty attribute, and that the official schemas reject.
"""
import copy

_MACHINE = "urn:ngsi-ld:ManufacturingMachine:org-a:PRESS-01"
_LOCATION = {"type": "Point", "coordinates": [-3.73, 40.31]}

VALID = {
    "AirQualityObserved": {
        "id": "urn:ngsi-ld:AirQualityObserved:org-a:AQ-001", "type": "AirQualityObserved",
        "dateObserved": "2026-12-15T10:52:18+00:00", "pm25": 23, "no2": 41, "location": _LOCATION,
        "dataProvider": "org-a", "source": "urn:org-a:iot-http",
    },
    "IndoorEnvironmentObserved": {
        "id": "urn:ngsi-ld:IndoorEnvironmentObserved:org-a:TEMP-001", "type": "IndoorEnvironmentObserved",
        "dateObserved": "2026-12-15T10:52:18+00:00", "temperature": 21.5, "relativeHumidity": 0.45,
        "location": _LOCATION, "dataProvider": "org-a", "source": "urn:org-a:iot-http",
    },
    "DeviceMeasurement": {
        "id": "urn:ngsi-ld:DeviceMeasurement:org-a:PRESS-01.pressure", "type": "DeviceMeasurement",
        "numValue": 153.9, "controlledProperty": "pressure", "unit": "BAR",
        "dateObserved": "2026-12-15T10:52:18+00:00", "refDevice": _MACHINE,
        "dataProvider": "org-a", "source": "urn:org-a:line-1",
    },
    "ManufacturingMachine": {
        "id": _MACHINE, "type": "ManufacturingMachine", "status": "running", "online": True,
        "dataProvider": "org-a", "source": "urn:org-a:line-1",
    },
    "ManufacturingMachineOperation": {
        "id": "urn:ngsi-ld:ManufacturingMachineOperation:org-a:WO-000001",
        "type": "ManufacturingMachineOperation", "machine": _MACHINE, "operationType": ["process"],
        "description": "Press 500 housings", "status": "ongoing", "result": "ok",
        "plannedStartAt": "2026-12-15T08:00:00Z", "plannedEndAt": "2026-12-15T16:00:00Z",
        "startedAt": "2026-12-15T08:05:00Z", "endedAt": "2026-12-15T15:50:00Z",
        "operationOutput": {"unitsPlanned": 500, "unitsProduced": 480},
        "dateCreated": "2026-12-14T17:00:00Z", "dateModified": "2026-12-15T15:50:00Z",
        "dataProvider": "org-a", "source": "urn:org-a:erp",
    },
    "Organization": {
        "id": "urn:ngsi-ld:Organization:org-a:C-0001", "type": "Organization",
        "name": "Acme Industrial", "legalName": "Acme Industrial", "taxID": "B12345678",
        "address": {"streetAddress": "Calle Mayor 1", "addressLocality": "Madrid",
                    "postalCode": "28013", "addressCountry": "ES"},
        "dateCreated": "2026-12-01T09:00:00Z", "dateModified": "2026-12-15T09:00:00Z",
        "dataProvider": "org-a", "source": "urn:org-a:erp",
    },
    "InventoryItem": {
        "id": "urn:ngsi-ld:InventoryItem:org-a:SKU-1001.MAD-01", "type": "InventoryItem",
        "itemNumber": "SKU-1001", "warehouseID": "MAD-01", "physicalStock": 120,
        "name": "Hydraulic valve", "dateModified": "2026-12-15T10:00:00Z",
        "dataProvider": "org-a", "source": "urn:org-a:inventory",
    },
}


def _changed(model_type, **changes):
    entity = copy.deepcopy(VALID[model_type])
    entity.update(changes)
    return entity


def _without(model_type, *names):
    entity = copy.deepcopy(VALID[model_type])
    for name in names:
        del entity[name]
    return entity


INVALID = {
    "AirQualityObserved": [_changed("AirQualityObserved", pm25=-1)],
    "IndoorEnvironmentObserved": [
        _changed("IndoorEnvironmentObserved", temperature="N/A"),
        _changed("IndoorEnvironmentObserved", relativeHumidity=-0.05),
        _without("IndoorEnvironmentObserved", "dateObserved"),
    ],
    "DeviceMeasurement": [_changed("DeviceMeasurement", numValue="N/A")],
    "ManufacturingMachine": [_changed("ManufacturingMachine", online="yes")],
    "ManufacturingMachineOperation": [_changed("ManufacturingMachineOperation", status="done")],
    "Organization": [_changed("Organization", taxID=123)],
    "InventoryItem": [_without("InventoryItem", "physicalStock")],
}
