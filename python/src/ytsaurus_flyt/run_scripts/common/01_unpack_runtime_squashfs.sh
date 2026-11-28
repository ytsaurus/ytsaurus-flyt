# Unpack the SquashFS layers into $ROOT_DIR (from common/00_set_essentials.sh).
UNSQUASHFS=""
if command -v unsquashfs >/dev/null 2>&1; then
    UNSQUASHFS=$(command -v unsquashfs)
elif [ -x "$ROOT_DIR/flyt_unsquashfs" ]; then
    UNSQUASHFS="$ROOT_DIR/flyt_unsquashfs"
elif [ -f "$ROOT_DIR/flyt_unsquashfs" ]; then
    chmod +x "$ROOT_DIR/flyt_unsquashfs"
    UNSQUASHFS="$ROOT_DIR/flyt_unsquashfs"
fi
if [ -z "$UNSQUASHFS" ]; then
    echo "No unsquashfs (install squashfs-tools in the exec image, or upload flyt_unsquashfs with 'flyt build-layer base')" 1>&2
    exit 1
fi
# In layer order: a later layer overlays the earlier ones.
for _sq in {squashfs_layers}; do
    echo "Unpacking $_sq into $ROOT_DIR using $UNSQUASHFS..." 1>&2
    "$UNSQUASHFS" -f -d "$ROOT_DIR" "$ROOT_DIR/$_sq"
done
