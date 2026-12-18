import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.ChecksumFs;

public class NoPermLocalFs extends ChecksumFs {
    public NoPermLocalFs(URI uri, Configuration conf) throws IOException, URISyntaxException {
        super(new NoPermRawFs(uri, conf));
    }
}
