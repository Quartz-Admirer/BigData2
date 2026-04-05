#!/bin/bash
set -euo pipefail

export HADOOP_HOME=/usr/local/hadoop
export SPARK_HOME=/usr/local/spark
export PATH="${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin:${SPARK_HOME}/bin:${PATH}"

cat <<'EOF' > "${HADOOP_HOME}/etc/hadoop/workers"
cluster-slave-1
EOF

cat <<'EOF' > "${HADOOP_HOME}/etc/hadoop/slaves"
cluster-slave-1
EOF

configure_node() {
    local node="$1"
    local script
    script="$(cat <<'EOF'
mkdir -p /dev/shm/yarn-local /dev/shm/yarn-log /dev/shm/mapred-local
chmod 1777 /dev/shm/yarn-local /dev/shm/yarn-log /dev/shm/mapred-local
python3 - <<'PY'
from xml.etree import ElementTree as ET


def update(path, values):
    tree = ET.parse(path)
    root = tree.getroot()
    existing = {}
    for prop in root.findall("property"):
        name = prop.find("name")
        if name is not None and name.text:
            existing[name.text] = prop
    for key, value in values.items():
        prop = existing.get(key)
        if prop is None:
            prop = ET.SubElement(root, "property")
            name = ET.SubElement(prop, "name")
            value_element = ET.SubElement(prop, "value")
            name.text = key
        else:
            value_element = prop.find("value")
            if value_element is None:
                value_element = ET.SubElement(prop, "value")
        value_element.text = value
    tree.write(path, encoding="utf-8", xml_declaration=True)


update(
    "/usr/local/hadoop/etc/hadoop/yarn-site.xml",
    {
        "yarn.nodemanager.local-dirs": "/dev/shm/yarn-local",
        "yarn.nodemanager.log-dirs": "/dev/shm/yarn-log",
    },
)
update(
    "/usr/local/hadoop/etc/hadoop/mapred-site.xml",
    {
        "mapreduce.cluster.local.dir": "/dev/shm/mapred-local",
    },
)
PY
rm -rf /dev/shm/yarn-local/* /dev/shm/yarn-log/* /dev/shm/mapred-local/*
EOF
)"
    if [ "${node}" = "local" ]; then
        bash -lc "${script}"
        return
    fi
    ssh -o StrictHostKeyChecking=no "${node}" "${script}"
}

configure_node local
configure_node cluster-slave-1
"${HADOOP_HOME}/bin/yarn" --daemon stop nodemanager >/dev/null 2>&1 || true
ssh -o StrictHostKeyChecking=no cluster-slave-1 "/usr/local/hadoop/bin/yarn --daemon stop nodemanager >/dev/null 2>&1 || true"

"${HADOOP_HOME}/sbin/start-dfs.sh"
"${HADOOP_HOME}/sbin/start-yarn.sh"
mapred --daemon start historyserver
sleep 10
hdfs dfsadmin -safemode leave || true
hdfs dfs -mkdir -p /user/root
jps -lm
hdfs dfsadmin -report
