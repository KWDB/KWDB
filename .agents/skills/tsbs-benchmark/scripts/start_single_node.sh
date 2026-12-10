# Pattern 3 (A/B comparison) exports TSBS_UTILS_SH=<session>/harness/utils.sh
# so startup semantics (e.g. setsid, WAL, buffer pool) never depend on the
# checked-out commit's .agents content.
TSBS_UTILS_SH="${TSBS_UTILS_SH:-$(git rev-parse --show-toplevel)/.agents/skills/tsbs-benchmark/scripts/utils.sh}"
source "${TSBS_UTILS_SH}"

start_single_node tsbs_n1

# Cluster settings MUST match the standard QA/pipeline TSBS flow, so apply the
# canonical file from qa/tsbs_test instead of maintaining a duplicate copy.
${KWBIN} sql --insecure --host="${host_ip}:${listenport}" < "${QA_DIR}/tsbs_test/cluster_settings/general.sql"

# Pipeline re-applies insert-direct and parallel degree as runtime settings per
# scenario. Defaults match general.sql (idempotent); env overrides take effect
# here. INSERT_DIRECT is validated when utils.sh is sourced.
case "${INSERT_DIRECT}" in
    0) insert_direct_enabled="false" ;;
    1) insert_direct_enabled="true" ;;
esac
${KWBIN} sql --insecure --host="${host_ip}:${listenport}" \
    --execute="set cluster setting server.tsinsert_direct.enabled = ${insert_direct_enabled};"
${KWBIN} sql --insecure --host="${host_ip}:${listenport}" \
    --execute="set cluster setting ts.parallel_degree = ${PARALLEL_DEGREE};"

# ts.force_sync_file.enabled: QA general.sql forces false; keep this as a
# skill-side toggle (default false) applied after general.sql so it can be
# turned on per run without editing the QA-owned file.
${KWBIN} sql --insecure --host="${host_ip}:${listenport}" \
    --execute="set cluster setting ts.force_sync_file.enabled = ${TS_FORCE_SYNC_FILE};"
