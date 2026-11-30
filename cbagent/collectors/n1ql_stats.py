from cbagent.collectors.collector import CouchbaseCollector


class N1QLStats(CouchbaseCollector):

    COLLECTOR = "n1ql_stats"
    COLLECTOR_FLAG = "n1ql_stats"

    def _get_n1ql_stats(self):
        samples = self.get_http(path="/pools/default/buckets/@query/stats")
        stats = {}
        for metric, values in samples['op']['samples'].items():
            # A cluster without the query service (e.g. a columnar cluster) returns no samples
            if not values:
                continue
            metric = metric.replace('/', '_')
            stats[metric] = values[-1]  # only the most recent sample
        return stats

    def sample(self):
        stats = self._get_n1ql_stats()
        if stats:
            self.update_metric_metadata(stats.keys())
            self.store.append(stats,
                              cluster=self.cluster,
                              collector=self.COLLECTOR)

    def update_metadata(self):
        self.mc.add_cluster()
