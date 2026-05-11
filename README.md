# Heraclius

An independent implementation of ["Heraclius: A Byzantine Fault Tolerant Database System with Potential for Modern Payments Systems"](https://www.federalreserve.gov/econres/feds/files/2025012pap.pdf) in Go.

## Getting Started

### Build code

```
make all
```

### Run Unit Tests

```
make test
```

### Basic Demo of Functionality 

Requires Docker.

```
test/docker/demo.sh
```

### genconfig

Generates configs and keys for nodes.

```
./bin/genconfig -shards 1 -coordinators 1 -nodes-per-cluster 4 -out ./configs
```