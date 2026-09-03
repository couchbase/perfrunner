from cbagent.collectors.libstats.remotestats import RemoteStats, parallel_task


class PSStats(RemoteStats):

    METRICS = (
        ("rss", 1024),    # kB -> B
        ("vsize", 1024),
    )

    PS_CMD = "ps -eo pid,rss,vsize,comm | " \
        "grep {} | grep -v grep | sort -n -k 2 | tail -n 1"

    # Unfiltered, with ppid: get_samples_summed resolves worker children by parentage.
    PS_CMD_ALL = "ps -eo pid,ppid,rss,vsize,comm"

    TOP_CMD = "top -b -n2 -d{0} -p {1} | grep '^\\s*{1}' | tail -n 1"

    # Unfiltered: get_samples_summed picks the rows for its pids.
    TOP_CMD_ALL = "top -b -n2 -d{0} -p {1}"

    MAX_TOP_INTERVAL = 10  # seconds

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        self.top_interval = min(max(1, self.interval - 1), self.MAX_TOP_INTERVAL)

    @parallel_task(server_side=True, stellar_gateway=False)
    def get_server_samples(self, process):
        return self.get_samples(process)

    @parallel_task(server_side=False, stellar_gateway=True)
    def get_stellar_samples(self, process):
        return self.get_samples(process)

    @parallel_task(server_side=False, stellar_gateway=False)
    def get_client_samples(self, process):
        return self.get_samples(process)

    @parallel_task(host_attr="mcp_hosts")
    def get_mcp_samples(self, process):
        return self.get_samples_summed(process)

    def get_samples(self, process):
        samples = {}

        stdout = self.run(self.PS_CMD.format(process), quiet=True)
        if stdout:
            for i, value in enumerate(stdout.split()[1:1 + len(self.METRICS)]):
                metric, multiplier = self.METRICS[i]
                title = f"{process}_{metric}"
                samples[title] = float(value) * multiplier
            pid = stdout.split()[0]
        else:
            return samples

        stdout = self.run(self.TOP_CMD.format(self.top_interval, pid),
                          quiet=True)
        if stdout:
            # `top`'s batch output can come back shorter than the usual 12-column
            # process line - e.g. the target host's terminfo/ncurses install is broken,
            # or `process` exited between the ps and top calls above. Either way this
            # is a missed CPU sample, not a reason to lose the rss/vsize already
            # collected, so treat it as absent rather than letting it raise.
            fields = stdout.split()
            try:
                samples[f"{process}_cpu"] = float(fields[8])
            except (IndexError, ValueError):
                pass
        return samples

    def get_samples_summed(self, process):
        """Sum resource usage across a supervisor and its worker children.

        `couchbase-mcp-server --workers N` starts its workers with the "spawn" start method,
        so their comm is the interpreter name (e.g. "python3"), not `process`. The supervisor
        is found by comm and its workers by ppid. One `ps` call gives pid/ppid/rss/vsize and
        one `top` call gives CPU.
        """
        samples = {}

        stdout = self.run(self.PS_CMD_ALL, quiet=True)
        if not stdout:
            return samples

        rows = {}  # pid -> (ppid, rss, vsize, comm)
        for line in stdout.strip().splitlines():
            parts = line.split(None, 4)
            if len(parts) < 5 or not parts[0].isdigit():
                continue  # header row or malformed
            pid, ppid, rss, vsize, comm = parts
            rows[pid] = (ppid, float(rss), float(vsize), comm.strip())

        supervisor_pids = {pid for pid, (_, _, _, comm) in rows.items() if comm == process}
        if not supervisor_pids:
            return samples

        pids = set(supervisor_pids)
        for pid, (ppid, _, _, _) in rows.items():
            if ppid in supervisor_pids:
                pids.add(pid)

        rss_total = sum(rows[p][1] for p in pids)
        vsize_total = sum(rows[p][2] for p in pids)
        samples[f"{process}_rss"] = rss_total * 1024
        samples[f"{process}_vsize"] = vsize_total * 1024
        samples[f"{process}_num_processes"] = len(pids)

        stdout = self.run(
            self.TOP_CMD_ALL.format(self.top_interval, ",".join(pids)),
            quiet=True,
        )
        cpu_by_pid = {}
        if stdout:
            for line in stdout.strip().splitlines():
                cols = line.split()
                # top emits two full snapshots; re-assigning by pid on each
                # match keeps only the last (post-interval) reading per pid,
                # regardless of how many summary/header lines fall between
                # them.
                if cols and cols[0] in pids:
                    try:
                        cpu_by_pid[cols[0]] = float(cols[8])
                    except (IndexError, ValueError):
                        continue  # short or malformed line, as in get_samples
        samples[f"{process}_cpu"] = sum(cpu_by_pid.values())
        return samples
