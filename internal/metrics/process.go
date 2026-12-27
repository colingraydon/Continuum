package metrics

// The process_* families, with client_golang's names and HELP text. Linux
// (process_linux.go) exports all nine from /proc, as client_golang did through
// procfs. Other systems export the subset the standard library can reach; see
// process_darwin.go and process_other.go.
var (
	descCPU       = desc{"process_cpu_seconds_total", "Total user and system CPU time spent in seconds."}
	descOpenFDs   = desc{"process_open_fds", "Number of open file descriptors."}
	descMaxFDs    = desc{"process_max_fds", "Maximum number of open file descriptors."}
	descVSize     = desc{"process_virtual_memory_bytes", "Virtual memory size in bytes."}
	descMaxVSize  = desc{"process_virtual_memory_max_bytes", "Maximum amount of virtual memory available in bytes."}
	descRSS       = desc{"process_resident_memory_bytes", "Resident memory size in bytes."}
	descStartTime = desc{"process_start_time_seconds", "Start time of the process since unix epoch in seconds."}
	descNetRx     = desc{"process_network_receive_bytes_total", "Number of bytes received by the process over the network."}
	descNetTx     = desc{"process_network_transmit_bytes_total", "Number of bytes sent by the process over the network."}
)

// The process collectors are snapshotCollectors: a value one cannot read is
// left out of that scrape, as client_golang did, rather than failing the
// whole scrape.
