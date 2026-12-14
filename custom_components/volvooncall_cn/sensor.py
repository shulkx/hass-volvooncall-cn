from __future__ import annotations

import logging

from homeassistant.components.sensor import SensorEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.entity import EntityCategory
from homeassistant.const import Platform

from . import VolvoCoordinator, VolvoEntity, metaMap, vehicle_attributes
from .volvooncall_cn import DOMAIN

_LOGGER = logging.getLogger(__name__)


async def async_setup_entry(
    hass: HomeAssistant,
    config_entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Configure sensors from a config entry created in the integrations UI."""
    coordinator: VolvoCoordinator = hass.data[DOMAIN][config_entry.entry_id]

    entities = []
    for idx, _ in enumerate(coordinator.data):
        entities.append(VolvoSensor(coordinator, idx, "distance_to_empty"))
        entities.append(VolvoSensor(coordinator, idx, "odo_meter"))
        entities.append(VolvoSensor(coordinator, idx, "fuel_amount"))
        entities.append(VolvoSensor(coordinator, idx, "fuel_average_consumption_liters_per_100_km"))
        entities.append(VolvoSensor(coordinator, idx, "service_warning_msg"))
        entities.append(VolvoConnectionStatusSensor(coordinator, idx, "connection_status"))
        for key in ("days_to_service", "distance_to_service", "engine_hours_to_service",
                    "last_report_time", "subscription_end",
                    "last_trip_distance", "last_trip_fuel", "last_trip_average_consumption",
                    "last_trip_duration", "last_trip_end_time"):
            entities.append(VolvoSensor(coordinator, idx, key))
        # entities.append(VolvoSensor(coordinator, idx, "fuel_amount_level"))

    async_add_entities(entities)


class VolvoSensor(VolvoEntity, SensorEntity):
    """An entity using CoordinatorEntity.

    The CoordinatorEntity class provides:
      should_poll
      async_update
      async_added_to_hass
      available
    """

    def __init__(self, coordinator, idx, metaMapKey):
        """Pass coordinator to CoordinatorEntity."""
        super().__init__(coordinator, idx, metaMapKey, Platform.SENSOR)
        meta = metaMap[metaMapKey]
        # Set before the entity is added: the registry records the category
        # then, and the first state already carries unit and state class.
        self._attr_native_unit_of_measurement = meta.get("unit")
        if "state_class" in meta:
            self._attr_state_class = meta["state_class"]
        if "entity_category" in meta:
            self._attr_entity_category = meta["entity_category"]
        # The coordinator has polled once before platforms are set up, so the
        # sensor shows that poll instead of unknown until the next one.
        self._read_vehicle()

    def _read_vehicle(self) -> None:
        """Copy the vehicle's current value and attributes."""
        vehicle = self.coordinator.data[self.idx]
        self._attr_native_value = vehicle.get(self.metaMapKey)
        if "attributes" in metaMap[self.metaMapKey]:
            self._attr_extra_state_attributes = vehicle_attributes(vehicle, self.metaMapKey)

    @callback
    def _handle_coordinator_update(self) -> None:
        """Handle updated data from the coordinator."""
        self._read_vehicle()
        self.async_write_ha_state()


class VolvoConnectionStatusSensor(VolvoEntity, SensorEntity):
    """Sensor for connection status with last update time as attribute."""

    def __init__(self, coordinator, idx, metaMapKey):
        """Pass coordinator to CoordinatorEntity."""
        super().__init__(coordinator, idx, metaMapKey, Platform.SENSOR)
        # Set entity_category to diagnostic
        self._attr_entity_category = EntityCategory.DIAGNOSTIC
        self._read_vehicle()

    def _read_vehicle(self) -> None:
        """Copy the connection status and its details."""
        vehicle = self.coordinator.data[self.idx]
        self._attr_native_value = vehicle.connection_status
        # Add last_update_time as an attribute
        self._attr_extra_state_attributes = {
            "last_update_time": vehicle.last_update_time.isoformat() if vehicle.last_update_time else None,
            "consecutive_failures": vehicle._consecutive_failures,
            "cache_info": vehicle.get_cache_info(),
        }

    @callback
    def _handle_coordinator_update(self) -> None:
        """Handle updated data from the coordinator."""
        self._read_vehicle()
        self.async_write_ha_state()
