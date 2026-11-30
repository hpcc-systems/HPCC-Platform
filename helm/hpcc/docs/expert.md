# Available global/expert settings in HPCC helm chart

The 'expert' section under 'global' of the values.yaml should be used to define low-level, testing or developer settings,
i.e. in most deployments, it should remain empty.

This is an example of what the global/expert section might look like:
```
global:
  expert:
    numRenameRetries: 3
    maxConnections: 10
    keepalive:
      time: 200
      interval: 75
      probes: 9
    regex:
      cacheSize: 500
    memoryCoreDump:
      mode: auto # { auto, on, off }
      intervalSecs: 10
      #thresholdMB: 7500 # supersedes 'auto' mode if set
      #incrementMB: 100
      #useVforkAndGcore: true # (default: false) uses vfork()+exec(gcore), instead of fork()+abort()
      #suspendParent: true # (default: false). Suspend parent process during core dump (involves intermediate reaper process)
    useJemalloc: true
```

NB: Some components (e.g. DfuServer and Thor) also have an 'expert' settings area (see values schema) that can be used for relavent settings
on a per component instance basis, rather than setting them globally.

Planes can also have an expert section (see Plane Expert Settings section)


The following options are currently available:

## numRenameRetries (unsigned)

If set to a positive number, the platform will re-attempt to perform a rename of a physical file on failure (after a short delay).
This should not normally be needed, but on some file systems it may help mitigate issues where the file has just been closed and not exposed
correctly at the posix layer.

## maxConnections (unsigned)

This is a DFU Server setting.
If set, it will limit the maximum number of parallel connections and partition streams that will be active at any one time.
By default a DFU job will run as many active connection/streams as there are partitions involved in the spray, limited to an absolute maximum of 800.
Setting maxConnections can be set to reduce this concurrency.
This might be helpful in some scenarios where the concurrency is causing network congestion and degraded performance.

## keepalive (time: unsigned, interval: unsigned, probes: unsigned)

See keepalive example above.
If set, these settings will override the system default socket keepalive settings each time the platform creates a socket.
This may be useful in some scenarios if the connections would otherwise be closed prematurely by external factors (e.g. firewalls).
An example of this is that Azure instances will close sockets that have been idle for greater than 4 minutes that are connected
outside of its networks.

## useTLSProxy (Roxie service setting)

Enables TLS PROXY protocol v1/v2 header parsing on a Roxie TLS service listener. This allows Roxie to log the original
client address supplied to a load balancer. It defaults to `false` and has no effect on other listeners.

Only enable this setting on a listener behind a trusted load balancer configured to send TLS PROXY protocol headers. Any
client that can connect directly to that listener may send a PROXY header and spoof its source address.

Configure the setting on the specific service, alongside its TLS configuration:

```
roxie:
- name: myroxie
  services:
  - name: external
    servicePort: 19876
    tls: true
    useTLSProxy: true
```

## saveQueryDlls (boolean)

This is a Thor only setting. Default: false
If false, query dlls are loaded directly from the default 'dll' plane by both the Thor manager and Thor workers.
If true, query dlls will be saved and cached in local temporary storage and serialized to the workers.
Saving and serializing the query dlls may speed up queries if the 'dll' plane is backed by slow storage (e.g. blob storage).

## exceptionHandler (list of { class: string, code: unsigned, cmd: string })

Exception handlers can be added at a global or per component level.
Each exception handler must define the 'class' (one of "string", "errno", "os", "socket") and 'code' number of the exception to handle, and the command to run ('cmd').
Example exception handler configured for a disk full exception :
```
exceptionHandler:
- class: "os"
  code: 28
  cmd: "bash -c 'ls -lt /var/lib/HPCCSystems; echo next; ls -lt /var/lib/HPCCSystems/hpcc-spill'"
```

Handled exceptions will run the defined command and capture the output in a file in the debug plane with a filename of the following form: "exception-\<code\>-\<datestamp\>.log"

## allowForeign (boolean)

Foreign file reads (~foreign::) are forbidden by default since the official santioned secure route is to use the DFS
service via remote file reads with the ~remote:: syntax.
Setting expert.allowForeign to true, enables foreign access for compatibility with legacy bare-metal environments
that have their Dali and Dafilesrv's open.

## foreignSequentialBlockedIOSizeK (unsigned)

Controls the block size (in KB) used for sequential foreign index reads.

Defaults: 4096 (4 MB) in containerized environments, 0 (system default) in bare-metal environments.
Setting to 0 disables blocked IO and uses the system default.

## foreignRandomBlockedIOSizeK (unsigned)

Controls the block size (in KB) used for random foreign reads (e.g. filtered index reads).
If not set, `foreignSequentialBlockedIOSizeK` is used as the fallback value.
Defaults: 64 (64 KB) in containerized environments, 0 (system default) in bare-metal environments.
Setting to 0 disables blocked IO and uses the system default.

## regex (cacheSize: unsigned)

See the regex example above.  If set, this should be added at the global level.
The default value is 500.  Set to zero to disable the cache.
This value is applied at the process level:  Each Thor worker, Roxie process, and hthor worker receives
its own cache.  Threads/channels within a process share that process's cache.

## useJemalloc (boolean)

If set to true, components will use jemalloc memory allocator via LD_PRELOAD.
jemalloc can provide better memory allocation performance and lower fragmentation compared to the default glibc allocator.
This setting can be applied globally or on a per-component basis via the component's expert section.
Default: true

Note: jemalloc is automatically disabled when valgrind is enabled for a component, as valgrind requires its own memory management.

Example of disabling jemalloc globally:
```
global:
  expert:
    useJemalloc: false
```

Example of disabling jemalloc for a specific Thor component:
```
thor:
- name: mythor
  expert:
    useJemalloc: false
```

Note: This requires that libjemalloc is installed in the container image at /usr/lib/x86_64-linux-gnu/libjemalloc.so.2

## useIOUring (boolean)

If set to true (default) in the component's expert section, enables io_uring
for asynchronous I/O operations including:
- Multishot accept for incoming socket connections (eliminates separate accept threads)
- Asynchronous socket reads for established connections
- Asynchronous socket writes/sends (Roxie worker communication)

io_uring provides significantly better performance for high-throughput network operations by reducing context switches
and system call overhead. This feature requires Linux kernel 5.19+ (for multishot accept) and liburing support.

If io_uring is not available on the system, the platform will automatically fall back to traditional select/epoll-based I/O.

Setting this to false in a component's expert section disables io_uring for
that component, forcing use of traditional I/O mechanisms for its io_uring
operations. This can be useful for:
- Testing and debugging
- Compatibility with older kernels
- Troubleshooting performance issues

Default: true

Example of disabling io_uring for a specific Roxie component:
```
roxie:
- name: myroxie
  expert:
    useIOUring: false
```

The io_uring factory reads `expert/@useIOUring` from the component
configuration, following the usual component-scoped expert-setting semantics.
A value present only under `global.expert` is not a global override for this
setting. Set the option on each component that should disable io_uring. Roxie
components can alternatively set `iouring.disabled: true` to suppress the
listener and worker-result processors that use that subtree.

Roxie also has a separate `@workerSendUseIOUring` topology setting that
controls only worker-to-worker send operations (see Roxie documentation for
details). Disabling it does not disable listener rings.

## useTLSIOUring (boolean)

Controls whether TLS (SSL/TLS encrypted) socket operations use io_uring for asynchronous I/O. This setting provides 
granular control over io_uring usage specifically for TLS communications, separate from general io_uring usage.

Default: false (disabled for backward compatibility)

When set to true, TLS async operations (accept, connect, read, write) will use io_uring when available.
When set to false, TLS operations fall back to synchronous I/O even if io_uring is enabled and available.

This setting only has effect when `expert/@useIOUring` is also enabled in the
same component. The hierarchy is:
1. If the component's `expert/@useIOUring` is false, its io_uring operations are disabled (including TLS)
2. If the component's `expert/@useIOUring` is true and `expert/@useTLSIOUring` is false, TLS uses sync I/O but other operations can use io_uring
3. If both are true, TLS operations use io_uring for async I/O

Use cases for disabling TLS io_uring while keeping general io_uring enabled:
- Debugging TLS-specific issues without affecting other async I/O
- Working around potential TLS/io_uring interaction issues
- Testing performance differences between sync and async TLS
- Compatibility with specific TLS configurations or certificate setups

Example of enabling TLS io_uring for a specific component:
```
esp:
- name: eclwatch
  expert:
    useIOUring: true
    useTLSIOUring: true
```

`useTLSIOUring` is also read from component configuration; a value present
only under `global.expert` is not a global override for this setting.

## fileSizeCheckMode (unsigned)

Controls how Thor write activities verify expected disk file sizes against actual filesystem sizes.
This setting currently applies to Thor index writes, disk writes

Values:
- 0 (default): Verify with retries. Compares expected size (from writer statistics) against IFile::size() with up to 5 retries and 200ms delays. Throws exception if mismatch persists.
- 1: Trust expected size. Returns the expected size from writer statistics without calling IFile::size(), avoiding filesystem queries entirely.
- 2: Call size() with warning. Always calls IFile::size() and returns the actual size, but logs a warning if it doesn't match the expected size (no error thrown).

Default: 0

Example:
```
global:
  expert:
    fileSizeCheckMode: 0
```


# Plane Expert Settings

## validatePlaneScript (list of { string })

Optional list of bash commands to execute within an init container in pods that use this plane.
This can be used to validate that the plane is healthy, e.g. that it is mounted as expected.
If the script returns a non-zero result, the init container and therefore the pod will fail.

## blockedFileIOKB (unsigned)

The optimal size to read and write sequential file io (e.g. for Azure Blob storage set to 4096)

## blockedRandomIOKB (unsigned)

The optimal size of random file io reads (e.g. index lookups).

## fileSyncWriteClose (boolean)

Perform a fsync ahead of file close operations.
Default: false

## concurrentWriteSupport (boolean)

Plane supports concurrent writing to a single physical file.
Default: false

## writeSyncMarginMs (unsigned)

Minimum time period between the publication of a logical file and when it can
be read. This setting will introduce a delay if a read operation is within this
margin period.
Should be set on planes backed by storage types that do not guarantee files are
ready to be read by any other consumer immediately, e.g. Azure Blob storage.
Default: 0

## safeStatBehaviour (unsigned)

Controls error behaviour of jfile stat() calls.
0 = fail on any unexpected error. NB: ENOENT and ENOTDIR as file not present.
1 = ignore EACCES - suppre exception, returns false.
2 = ignore all other errors - suppress exception, return false. This was the legacy behaviour.
Default: 0

## renameSupported (boolean)

Plane supports physical file part renaming.
Default: based on plane configuration. Planes based with 'pvc' and/or storageapi default to false. All others to true.

## memoryCoreDump (mode: string, intervalSecs: unsigned, thresholdMB: unsigned, incrementMB: unsigned, useVforkAndGcore: boolean, suspendParent: boolean)

See memoryCoreDump example above.
Defaulted off.
If enabled, monitors total memory usage once per 'intervalSecs' and if above 'thresholdMB' creates a core dump.
Further core files will be created if 'incrementMB' is set, and memory increases by more than that amount.
mode=auto will auto-config 'thresholdMB' to 95% of total memory, and 'incrementMB' to 4% of total memory,
meaning there will be at most 2 cores produced, one if detected >95% and another if detected >99%.
