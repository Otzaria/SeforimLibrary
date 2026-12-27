# Per-family model packages: model-pins/<profile>.env, by FAMILY_MODEL_PROFILES.
# Sourced after pins.env, with HERE pointing to this directory.
MODEL_PIN_KEYS=(PASSAGE_QUANTIZATION PASSAGE_PACKAGE_CHECKSUM QUERY_PACKAGE_CHECKSUM QUERY_GRAPH MODEL_REPO MODEL_REVISION MODEL_GRAPH)

select_model_profile() {
  local family=$1 entry profile="" key
  # Reset every model pin before switching families: a profile states its own.
  for key in "${MODEL_PIN_KEYS[@]}"; do printf -v "$key" '%s' ""; done
  MODEL_REMOTE_GRAPH=""; QUERY_REMOTE_GRAPH=""; MODEL_WORKER_KIND=meivin; MODEL_TOKEN_BUDGET=32768; MODEL_MAX_BATCH=1024; MODEL_DEVICE=cuda; MODEL_EMBED_WINDOW=""; MODEL_WRITE_CHUNK=65536
  for entry in ${FAMILY_MODEL_PROFILES:-}; do
    [ "${entry%%:*}" != "$family" ] || profile=${entry#*:}
  done
  [[ "$profile" =~ ^[a-z0-9_-]+$ ]] || { echo "invalid model profile '$profile' for $family" >&2; return 64; }
  . "$HERE/model-pins/$profile.env" || return 64
  for key in "${MODEL_PIN_KEYS[@]}"; do
    [ -n "${!key}" ] || { echo "model-pins/$profile.env pins no $key for $family" >&2; return 64; }
  done
}
