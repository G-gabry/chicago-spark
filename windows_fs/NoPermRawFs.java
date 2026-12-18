import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.DelegateToFileSystem;

public class NoPermRawFs extends DelegateToFileSystem {
    public NoPermRawFs(URI uri, Configuration conf) throws IOException, URISyntaxException {
        super(uri, new NoPermRaw(), conf, uri.getScheme(), false);
    }
    @Override public int getUriDefaultPort() { return -1; }
}
