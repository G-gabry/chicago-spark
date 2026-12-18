import org.apache.hadoop.fs.LocalFileSystem;
public class NoPermLocal extends LocalFileSystem {
    public NoPermLocal() { super(new NoPermRaw()); }
}
