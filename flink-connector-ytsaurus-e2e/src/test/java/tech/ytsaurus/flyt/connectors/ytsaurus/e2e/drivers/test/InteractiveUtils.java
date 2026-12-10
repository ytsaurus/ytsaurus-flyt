package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test;

import java.awt.Desktop;
import java.io.IOException;
import java.net.URI;

import lombok.SneakyThrows;
import lombok.experimental.UtilityClass;
import lombok.extern.slf4j.Slf4j;

@UtilityClass
@Slf4j
public class InteractiveUtils {
    public static void browseOrPrint(URI uri) {
        if (!Desktop.isDesktopSupported() || !Desktop.getDesktop().isSupported(Desktop.Action.BROWSE)) {
            printURI(uri);
            return;
        }
        try {
            Desktop.getDesktop().browse(uri);
        } catch (IOException e) {
            log.error("Error browsing uri '{}'", uri, e);
            printURI(uri);
        }
    }

    @SneakyThrows
    public static void browseOrPrint(String uri) {
        browseOrPrint(new URI(uri));
    }

    private static void printURI(URI uri) {
        log.warn("Desktop browser is unsupported. Open in your browser: {}", uri);
    }
}
