#!/bin/bash
# Sync helper modules from Part 1 to Part 2
#
# This script copies the part1_autoloader directory to part2_sdp/
# so the DLT pipeline can import the shared helper modules.
#
# Run this after making changes to Part 1 helpers that you want
# to deploy to Part 2.

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SOURCE_DIR="$SCRIPT_DIR/../part1_autoloader"
TARGET_DIR="$SCRIPT_DIR/part1_autoloader"

echo "🔄 Syncing helper modules from Part 1 to Part 2..."
echo "   Source: $SOURCE_DIR"
echo "   Target: $TARGET_DIR"

# Remove existing copy if it exists
if [ -L "$TARGET_DIR" ]; then
    echo "   Removing symlink: $TARGET_DIR"
    rm "$TARGET_DIR"
elif [ -d "$TARGET_DIR" ]; then
    echo "   Removing existing directory: $TARGET_DIR"
    rm -rf "$TARGET_DIR"
fi

# Copy fresh version
echo "   Copying helpers..."
cp -r "$SOURCE_DIR" "$TARGET_DIR"

# Remove unnecessary files
echo "   Cleaning up..."
rm -rf "$TARGET_DIR/.ipynb_checkpoints"
rm -rf "$TARGET_DIR/__pycache__"
find "$TARGET_DIR" -name "*.pyc" -delete
find "$TARGET_DIR" -name "__pycache__" -type d -delete

# Optionally remove the notebook (not needed for deployment)
if [ -f "$TARGET_DIR/orders_pipeline.ipynb" ]; then
    echo "   Removing notebook (not needed for deployment)"
    rm "$TARGET_DIR/orders_pipeline.ipynb"
fi

echo "✅ Sync complete!"
echo ""
echo "📋 Next steps:"
echo "   1. Review changes: git status"
echo "   2. Deploy: databricks bundle deploy --target dev"
echo "   3. Run: databricks bundle run orders_pipeline --target dev"
