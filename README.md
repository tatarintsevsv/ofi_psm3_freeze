# PSM3 freeze
If EP on remote side was ended, but we still try to perform an
rma op, provider lacks the resources for initiate operation and
freezes inside AMSH_POLL_UNTIL() (on intranode communications)
or inside PSMI_BLOCKUNTIL() (on cross-node)


## Build
```
cmake .
make
```

## Running
Usage: ./ofi_psm3_freeze [-h host] [-p provider] [-i iters]

Where:
* -h - server host (client side only), if not set run as server
* -p - provider name (default psm3)
* -i - iterations count
* 
### Example
Server side:
`./ofi_psm3_freeze`

Clent side:
`./ofi_psm3_freeze -h 127.0.0.1`

