#!/usr/bin/env bash
# Эксперимент lab4: глубокий обход разреженного графа в JanusGraph.
#   NODES   — вершин exp_node (по умолчанию 100000)
#   WINDOW  — родитель вершины i выбирается из [i-WINDOW, i-1] (по умолчанию 50)
#   EXTRA   — доля вершин со вторым входящим ребром (по умолчанию 0.05)
#   DEPTHS  — глубины обхода
#   REPEATS — повторов на глубину (задержка = медиана/p95 по повторам)
#   KEEP=1  — не удалять граф эксперимента в конце (иначе запускается фоновое удаление,
#             прогресс: GET /api/graph/experiment/status)
. "$(dirname "$0")/lib.sh"

NODES=${NODES:-100000}
WINDOW=${WINDOW:-50}
EXTRA=${EXTRA:-0.05}
DEPTHS=${DEPTHS:-1,2,4,8,16,32,64,128,256,512}
REPEATS=${REPEATS:-5}

table() {
    python -c '
import json, sys
d = json.load(open(sys.argv[1], encoding="utf-8"))
g = d["graph"] or {}
print("граф: run=%s, вершин=%s, рёбер=%s, средняя степень=%s, генерация %s мс (%s эл/с)" % (
    d["run"], g.get("nodes"), g.get("edges"), g.get("avgDegree"), g.get("generateMs"), g.get("elementsPerSec")))
print("обход:", d["query"])
print("%6s %10s %10s %10s %10s %10s %10s %12s" % ("depth", "vertices", "edges", "dups", "median,ms", "p95,ms", "min,ms", "server,ms"))
for r in d["results"]:
    print("%6d %10d %10d %10d %10.2f %10.2f %10.2f %12.2f" % (r["depth"], r["reachedVertices"], r["edgesTraversed"],
          r["duplicatesFiltered"], r["medianMs"], r["p95Ms"], r["minMs"], r["serverMs"]))
' "$1"
}

banner "ожидание фонового удаления прежнего графа (если идёт)"
for _ in $(seq 720); do
    running=$(api GET /api/graph/experiment/status | python -c "import sys,json;print(json.load(sys.stdin)['resetRunning'])")
    [ "$running" = "False" ] && break
    sleep 5
done

banner "генерация разреженного графа: $NODES вершин, окно $WINDOW, extra $EXTRA"
api POST "/api/graph/experiment/generate?nodes=$NODES&window=$WINDOW&extra=$EXTRA" | tee "$RESULTS/graph_generate.json"; echo

banner "глубокий обход: глубины $DEPTHS, по $REPEATS повторов"
OUT="$RESULTS/graph_deep_n${NODES}_w${WINDOW}.json"
api POST "/api/graph/experiment/deep?depths=$DEPTHS&repeats=$REPEATS" > "$OUT"
table "$OUT" | tee "$RESULTS/graph_deep_console.txt"
echo "JSON: $OUT"

if [ "${KEEP:-0}" != "1" ]; then
    banner "фоновое удаление графа эксперимента"
    api DELETE /api/graph/experiment; echo
fi
