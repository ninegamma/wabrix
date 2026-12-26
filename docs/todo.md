# Todo

* Test more multi-worker and multi-queue examples.
* Implement flow direction.
* Bypass logic is implemented for the inspector plugin through its shared state
  and control events. `SetOperationalState` payload `2` sets bypass, while payload
  `0` or `1` clears it; `UpdateConfiguration` can also set bypass through
  `updates["bypass"]` equal to `true` or `1`. In bypass mode the inspector skips
  inspection and does not increment `packets_inspected` or `bytes_inspected`.
  There is no pipeline TOML `mode = "Bypass"` setting or `bypass_routes` node field;
  routing changes are structural configuration changes outside this control-event
  bypass mechanism.
