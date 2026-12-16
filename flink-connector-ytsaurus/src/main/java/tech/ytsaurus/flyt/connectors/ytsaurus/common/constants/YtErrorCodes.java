package tech.ytsaurus.flyt.connectors.ytsaurus.common.constants;

/**
 * See <a href="https://github.com/ytsaurus/ytsaurus/blob/main/yt/yt/client/tablet_client/public.h">client</a>
 */
public interface YtErrorCodes {
    int TABLET_NOT_MOUNTED = 1702;

    // See yt/yt/client/hive/public.h.
    int UNKNOWN_CELL = 2203;

    int NODE_LOCKED_BY_MOUNT_UNMOUNT = 1706;

    int NODE_ALREADY_EXISTS = 501;
}
