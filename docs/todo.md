* test more multi-worker and multi-queue examples
* implement flow direction
* implement the bypass logic: e.g
```toml
schema_version = 1
  [pipelines."multi_bridge"]
  workers = [0, 1]
  mode = "Bypass"
  [pipelines."multi_bridge".desired_state]
  mode = "running"

  [pipelines."multi_bridge".nodes."rx_eth0"]
  type = "BatchRxNode"
  routes = ["deep_inspection_engine"]
  bypass_routes = ["tx_eth1"]
  queues = [0, 1]
  [pipelines."multi_bridge".nodes."rx_eth0".args]
  interface = "eth0"

  [pipelines."multi_bridge".nodes."rx_eth1"]
  type = "BatchRxNode"
  routes = ["deep_inspection_engine"]
  bypass_routes = ["tx_eth0"]
  queues = [0, 1]
  [pipelines."multi_bridge".nodes."rx_eth1".args]
  interface = "eth1"

  [pipelines."multi_bridge".nodes."tx_eth0"]
  type = "BatchTxNode"
  queues = [0, 1]
  [pipelines."multi_bridge".nodes."tx_eth0".args]
  interface = "eth0"

  [pipelines."multi_bridge".nodes."tx_eth1"]
  type = "BatchTxNode"
  queues = [0, 1]
  [pipelines."multi_bridge".nodes."tx_eth1".args]
  interface = "eth1"
```
