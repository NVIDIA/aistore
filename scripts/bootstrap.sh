#!/bin/bash

# Optional environment variables used by the Go tests:
#   NUM_TARGET   - number of targets in CI/local test cluster
#   NUM_PROXY    - number of proxies in CI/local test cluster
#   NUM_CHUNKS   - when >0, number of PUT chunks for io contexts
#   REQUEST_AUTH - when "true", enables intra-cluster request authentication (auth.intra_cluster.request_auth)
#   RAND_NS      - when "true", generate buckets with random namespaces, e.g.: `ais://#ns123/bucket1`, `s3://#ns456/bucket2`, etc.
#   TEST_TAGS    - additional Go build tags used by integration tests
# See also:
# * api/env/README.md
# * docs/environment-vars.md
#
# Note: only BUCKET is mandatory for test invocation.

run_tests() {
  SECONDS=0

  if [[ -n "${RE}" ]]; then
    re="-run=${RE}"
  fi

  tests_dir="${AISTORE_PATH}/..."
  if [[ -n "${TESTS_DIR}" ]]; then
    tests_dir="${AISTORE_PATH}/${TESTS_DIR}"
  fi

  shuffle="-shuffle=on"
  if [[ -n "${SHORT}" ]]; then
    short="-short"
  fi

  if [[ -n "${CI_JOB_TIMEOUT}" ]]; then
    timeout="-timeout=${CI_JOB_TIMEOUT}s"
  elif [[ -n "${SHORT}" ]]; then
    timeout="-timeout=45m"
  else
    timeout="-timeout=4h"
  fi

  LOG_FILE=$(mktemp)
  TEST_RACE=${TEST_RACE:-false}
  TEST_CMD="go test"

  if [[ "${TEST_RACE}" == "true" ]]; then
    echo "Running with 'go test -race'"
    TEST_CMD="go test -race"
  fi

  # NOTE: cannot run tests in parallel (e.g. `-parallel 4`) because of ginkgo v2
  # ("Ginkgo detected configuration issues...")
  failed_tests=$(
    BUCKET="${BUCKET}" IOCTX_CHUNK_SIZE="${IOCTX_CHUNK_SIZE}" AIS_ENDPOINT="${AIS_ENDPOINT}" \
      ${TEST_CMD} -v -p 1 -tags "debug ${TEST_TAGS}" -count 1 ${timeout} ${short} ${shuffle} ${re} "${tests_dir}" 2>&1 \
    | tee "${LOG_FILE}" | tee -a /dev/stderr \
    | grep -ae "^---FAIL: Bench\|^--- FAIL: Test\|^FAIL[[:space:]]github.com/NVIDIA/.*$"; \
    exit ${PIPESTATUS[0]} # Exit with the status of the first command in the pipe(line).
  )
  exit_code=$?

  echo "Tests took: $((SECONDS/3600))h$(((SECONDS%3600)/60))m$((SECONDS%60))s"

  echo -e "\nTop-20 Slowest Tests:"
  grep -E '^--- (PASS|FAIL):' "${LOG_FILE}" \
    | sort -t'(' -k2,2nr \
    | head -20

  rm -f "${LOG_FILE}"

  if [[ $exit_code -ne 0 ]]; then
    echo "${failed_tests}"
    exit $exit_code
  fi
}

AISTORE_PATH="$(cd "$(dirname "$0")/../"; pwd -P)" ## NOTE: this assumes `bootstrap.sh` itself is one level below
SCRIPTS_DIR=${AISTORE_PATH}/scripts
EXTERNAL_SRC_REGEX=".*\(venv\|build\|3rdparty\|dist\|.idea\|.vscode\)/.*"

source ${SCRIPTS_DIR}/utils.sh
source ${SCRIPTS_DIR}/python_utils.sh

## NOTE: try `... run --fix` to auto-fix
case $1 in
lint)
  echo "Running lint..." >&2
  if [[ -z ${TAGS} ]]; then
    # using build tags from .golangci.yml
    golangci-lint --timeout=15m --max-issues-per-linter=0 run "${AISTORE_PATH}/..."
  else
    # using build tags from env
    golangci-lint --timeout=15m --build-tags="${TAGS}" run "${AISTORE_PATH}/..."
  fi
  exit $?
  ;;
lint-python)
  echo "Running lint for Python files"
      if ! lint_python_outside_sdk || ! lint_python_sdk; then
        echo "Python linting failed: Please fix the above lint errors."
        exit 1
      fi
  ;;
fmt)
  case $2 in
  --fix)
    echo "Running style fixing..." >&2

    echo ${AISTORE_PATH}

    gofmt -s -w ${AISTORE_PATH}
    python_format_fix
    ;;
  *)
    echo "Running style check..." >&2

    check_gomod
    check_deps
    check_files_headers
    check_python_formatting
    ;;
  esac
  ;;

spell)
  echo "Running spell check..." >&2
  case $2 in
  --fix)
    ${GOPATH}/bin/misspell -i "colour,importas,lustre" -w -locale=US ${AISTORE_PATH}
    ;;
  *)
    ${GOPATH}/bin/misspell -i "colour,importas,lustre" -error -locale=US "" ${AISTORE_PATH}
    ;;
  esac
  ;;

test-env)
  if [[ -z ${BUCKET} ]]; then
    echo "Error: missing environment variable: BUCKET=\"bucketname\""
    exit 1
  fi

  hash docker &>/dev/null
  if [[ $? -eq 0 ]]; then
    docker_running=$(docker container ls)
    if [[ $? -ne 0 ]]; then
      echo "Warning: Can't check if AIS is running from docker, verify that you have permissions for /var/run/docker.sock" >&2
    elif [[ $(echo ${docker_running} | grep ais) ]]; then
      echo "AIStore running on docker..." >&2
      exit 0
    fi
  fi

  if [[ -n ${KUBERNETES_SERVICE_HOST} ]]; then
    echo "AIStore running on Kubernetes..." >&2
    exit 0
  fi

  if [[ -n $(pgrep aisnode) ]]; then
    echo "AIStore running locally..." >&2
    exit 0
  fi

  if curl -s -X GET "${AIS_ENDPOINT}/v1/health?readiness=true"; then
    echo "AIStore detected on $AIS_ENDPOINT"
    exit 0
  fi

  echo "AIStore is not running, this causes some tests to fail! (to run, see: https://github.com/NVIDIA/aistore#local-non-containerized)" >&2
  echo -n "continue? [y/N] " >&2 && read ans && [[ ${ans:-N} =~ ^y(es)?$ ]]
  exit $?
  ;;

test-short)
  echo "Running short tests..." >&2
  SHORT="true" run_tests
  ;;

test-long)
  echo "Running long tests..." >&2
  run_tests
  ;;

test-run)
  echo "Running test with regex (${RE})..." >&2
  run_tests
  ;;

test-docker)
  docker_state=$(docker info >/dev/null 2>&1)
  if [[ $? -ne 0 ]]; then
    echo "Docker does not seem to be running, run it first and retry."
    exit 1
  fi

  echo "Running test in Docker..." >&2
  branch=$(git branch | grep \* | cut -d ' ' -f2)
  errs=$("${AISTORE_PATH}/deploy/test-in-docker/test.sh" --name=${branch} 2>&1 | tee -a /dev/stderr | grep -e "^--- FAIL: Bench\|^--- FAIL: Test"  )
  perror $1 "${errs}"
  ;;

test-bench)
  echo "Running benchmark tests..." >&2
  SCRIPTS_DIR=${AISTORE_PATH}/scripts
  . ${SCRIPTS_DIR}/bench.sh cmp --dir "${AISTORE_PATH}" --verbose --post-checkout "${SCRIPTS_DIR}/clean_deploy.sh --dir ${AISTORE_PATH}"
  ;;

bench)
  shift
  . ${SCRIPTS_DIR}/bench.sh
  ;;

clean-deploy)
  shift
  . ${SCRIPTS_DIR}/clean_deploy.sh
  ;;

dev-init)
  if [[ -z ${REMOTE} ]]; then
    echo "Missing environment variable: REMOTE=\"http://path/to/remote\""
    exit
  fi

  if [[ -z $(command -v git) ]]; then
    echo "'git' command not installed"
    exit 1
  elif [[ -z $(git remote -v | grep origin) ]]; then
    git remote add origin "${REMOTE}";
  else
    git remote set-url origin "${REMOTE}";
  fi
  exit 0
  ;;

*)
  echo "unsupported argument $1"
  exit 1
  ;;
esac
