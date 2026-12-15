#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EMR_RELEASE_LABEL="${EMR_RELEASE_LABEL:-emr-7.10.0}"
OUTPUT_DIR="${OUTPUT_DIR:-$ROOT_DIR/.artifacts/emr-serverless/$EMR_RELEASE_LABEL}"
S3_JARS_URI="${S3_JARS_URI:-}"
MVN_BIN="${MVN_BIN:-}"
MAVEN_REPO_LOCAL="${MAVEN_REPO_LOCAL:-${TMPDIR:-/tmp}/bankstream-maven-repository}"
MAVEN_USER_HOME="${MAVEN_USER_HOME:-${TMPDIR:-/tmp}/bankstream-maven-home}"

case "$EMR_RELEASE_LABEL" in
  emr-7.10.0)
    SPARK_VERSION=3.5.5
    MSK_IAM_AUTH_VERSION=2.3.2
    ;;
  *)
    echo "Unsupported EMR release '$EMR_RELEASE_LABEL'. Add its exact Spark/MSK IAM versions before packaging." >&2
    exit 2
    ;;
esac

if [[ -z "$MVN_BIN" ]]; then
  if command -v mvn >/dev/null 2>&1; then
    MVN_BIN="mvn"
  else
    MVN_BIN="$ROOT_DIR/infrastructure/terraform/aws/dependencies/mvnw"
  fi
fi
command -v "$MVN_BIN" >/dev/null 2>&1 || [[ -x "$MVN_BIN" ]] \
  || { echo "Maven is unavailable; install Maven or restore the checked-in Maven Wrapper." >&2; exit 2; }
command -v jar >/dev/null 2>&1 || { echo "A JDK is required (jar not found)." >&2; exit 2; }
command -v shasum >/dev/null 2>&1 || { echo "shasum is required." >&2; exit 2; }
export MAVEN_USER_HOME

POM="$ROOT_DIR/infrastructure/terraform/aws/dependencies/pom.xml"
JAR_DIR="$OUTPUT_DIR/jars"
mkdir -p "$OUTPUT_DIR"
if [[ -d "$JAR_DIR" ]]; then
  find "$JAR_DIR" -maxdepth 1 -type f -name '*.jar' -delete
fi
mkdir -p "$JAR_DIR"

"$MVN_BIN" -B -f "$POM" dependency:copy-dependencies \
  -DincludeScope=runtime \
  -DoutputDirectory="$JAR_DIR" \
  -Dmaven.repo.local="$MAVEN_REPO_LOCAL"

connector="$JAR_DIR/spark-sql-kafka-0-10_2.12-$SPARK_VERSION.jar"
[[ -s "$connector" ]] || { echo "Kafka connector artifact missing: $connector" >&2; exit 1; }
jar tf "$connector" | grep -q '^org/apache/spark/sql/kafka010/KafkaSourceProvider.class$' \
  || { echo "Kafka connector JAR is missing KafkaSourceProvider." >&2; exit 1; }

for prefix in "spark-token-provider-kafka-0-10_2.12-$SPARK_VERSION" "kafka-clients-"; do
  compgen -G "$JAR_DIR/$prefix*.jar" >/dev/null \
    || { echo "Required Kafka runtime dependency missing: $prefix*.jar" >&2; exit 1; }
done
for emr_provided in hadoop-client-runtime hadoop-client-api hadoop-aws spark-tags_2.12 scala-library slf4j-api commons-pool2; do
  if compgen -G "$JAR_DIR/$emr_provided-*.jar" >/dev/null; then
    echo "Unexpected EMR-provided JAR in bundle: $emr_provided" >&2
    exit 1
  fi
done

jar_count=0
for artifact in "$JAR_DIR"/*.jar; do
  [[ -s "$artifact" ]] || { echo "Empty dependency artifact: $artifact" >&2; exit 1; }
  jar tf "$artifact" >/dev/null
  jar_count=$((jar_count + 1))
done
(( jar_count > 0 )) || { echo "No dependency JARs were resolved." >&2; exit 1; }

(
  cd "$OUTPUT_DIR"
  shasum -a 256 jars/*.jar > SHA256SUMS
)

cat > "$OUTPUT_DIR/DEPENDENCIES.md" <<EOF
EMR release: $EMR_RELEASE_LABEL
Spark version: $SPARK_VERSION
Scala binary version: 2.12
Kafka connector: org.apache.spark:spark-sql-kafka-0-10_2.12:$SPARK_VERSION
MSK IAM auth: AWS-provided in the EMR runtime (aws-msk-iam-auth $MSK_IAM_AUTH_VERSION)
Resolved runtime JAR count: $jar_count

The MSK IAM JAR is intentionally not duplicated in this bundle. Add it only when targeting an EMR release that does not provide it, after checking that release's component versions.
EOF

if [[ -n "$S3_JARS_URI" ]]; then
  [[ "$S3_JARS_URI" == s3://* ]] || { echo "S3_JARS_URI must begin with s3://" >&2; exit 2; }
  jar_uris=()
  for artifact in "$JAR_DIR"/*.jar; do
    jar_uris+=("$S3_JARS_URI/$(basename "$artifact")")
  done
  jars_csv="$(IFS=,; printf '%s' "${jar_uris[*]}")"
  printf '%s\n' "--conf spark.jars=$jars_csv" > "$OUTPUT_DIR/spark-submit-parameters.txt"
  echo "Staged dependency URIs are listed in $OUTPUT_DIR/spark-submit-parameters.txt"
  echo "Upload command (printed only; not executed):"
  printf 'aws s3 cp --recursive %q %q --exclude %q --include %q\n' \
    "$JAR_DIR/" "$S3_JARS_URI/" '*' '*.jar'
else
  echo "Set S3_JARS_URI=s3://YOUR_BUCKET/artifacts/$EMR_RELEASE_LABEL/jars to generate S3 job parameters and a copy command."
fi

echo "PASS resolved and verified $jar_count JAR(s) in $JAR_DIR"
echo "No AWS CLI command was run."
