"""Chart of the DataNode failure from results/task1_failover.log (written by task1_hdfs.sh)."""
import re
from datetime import datetime
import matplotlib.pyplot as plt

RES = '/home/jovyan/results'
SERIES = {'NumLiveDataNodes': 'live DataNodes', 'StaleDataNodes': 'stale', 'UnderReplicatedBlocks': 'under-replicated',
          'PendingReplicationBlocks': 'pending replication', 'ExcessBlocks': 'excess'}
states, events = [], []
for line in open(f'{RES}/task1_failover.log'):
    if m := re.match(r'(\d\d:\d\d:\d\d) (.+)', line):
        t = datetime.strptime(m[1], '%H:%M:%S')
        if 'NumLiveDataNodes=' in m[2]:
            states.append((t, {k: int(v) for k, v in re.findall(r'(\w+)=(\d+)', m[2])}))
        else:
            events.append((t, m[2]))

start = next(t for t, e in events if e.startswith('STOP'))
sec = lambda t: (t - start).total_seconds()
plt.figure(figsize=(11, 4))
for key, label in SERIES.items():
    plt.step([sec(t) for t, _ in states], [s[key] for _, s in states], where='post', label=label)
for t, e in events:
    plt.axvline(sec(t), color='grey', ls=':', lw=1)
    plt.text(sec(t), 7, e.split(' (')[0][:24], rotation=90, va='top', ha='right', fontsize=7)
plt.title('DataNode failure and recovery timeline')
plt.xlabel('seconds since datanode2 was stopped'); plt.ylabel('count')
plt.legend(fontsize=8, ncol=5, loc='upper center', bbox_to_anchor=(0.5, -0.15))
plt.tight_layout(); plt.savefig(f'{RES}/chart_failover_timeline.png', dpi=130)
