import java.io.File;
import java.io.IOException;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.fs.permission.FsPermission;

// Local file system that does not ask Windows for file permissions (so winutils is not needed)
public class NoPermRaw extends RawLocalFileSystem {
    private FileStatus fix(FileStatus s) {
        return new FileStatus(s.getLen(), s.isDirectory(), 1, 33554432L, s.getModificationTime(),
                s.getModificationTime(), FsPermission.getDefault(), "user", "group", s.getPath());
    }
    @Override public void setPermission(Path p, FsPermission perm) throws IOException { }
    @Override public void setOwner(Path p, String u, String g) throws IOException { }
    @Override public FileStatus getFileLinkStatus(Path f) throws IOException { return getFileStatus(f); }
    @Override public FileStatus getFileStatus(Path f) throws IOException { return fix(super.getFileStatus(f)); }
    @Override public FileStatus[] listStatus(Path f) throws IOException {
        File dir = pathToFile(f);
        if (!dir.exists()) throw new java.io.FileNotFoundException("File " + f + " does not exist");
        if (dir.isFile()) return new FileStatus[]{ getFileStatus(f) };
        File[] kids = dir.listFiles();
        if (kids == null) return new FileStatus[0];
        FileStatus[] out = new FileStatus[kids.length];
        for (int i = 0; i < kids.length; i++) out[i] = getFileStatus(new Path(f, kids[i].getName()));
        return out;
    }
}
