
# Create directories
SUBMISSION_DIR="target/submission"
PROJECT_DIR="${SUBMISSION_DIR}/project"
EXTRA_DIR="${SUBMISSION_DIR}/extra"
mkdir -p "$PROJECT_DIR"
mkdir -p "$EXTRA_DIR"
mkdir -p "$EXTRA_DIR/coverage"
mkdir -p "$EXTRA_DIR/scripts"

echo "Packaging main project files..."
cp Cargo.toml README.md Dockerfile "$PROJECT_DIR/"
cp -r src "$PROJECT_DIR/"
(cd "$SUBMISSION_DIR" && zip -r project.zip project)
echo "✅ Main project archive created at ${SUBMISSION_DIR}/project.zip"

echo "Packaging extra materials..."
if [ -f "scripts/bench.txt" ]; then
    cp scripts/bench.txt "$EXTRA_DIR/"
fi
cp scripts/bench.sh scripts/gcov.sh scripts/work.lua scripts/k8s.sh scripts/k8s.yml "$EXTRA_DIR/scripts"
cp -r coverage "$EXTRA_DIR/coverage"
(cd "$SUBMISSION_DIR" && zip -r extra.zip extra)
echo "✅ Extra materials archive created at ${SUBMISSION_DIR}/extra_materials.zip"
echo ""

echo "--- 🎉 All tasks completed successfully! ---"
echo "Submission files are located in: ${SUBMISSION_DIR}"