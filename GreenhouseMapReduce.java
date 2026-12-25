import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class GreenhouseMapReduce {
    public static class SensorMapper
            extends Mapper<LongWritable, Text, Text, IntWritable> {
        @Override
        protected void map(LongWritable offset, Text line, Context context)
                throws IOException, InterruptedException {
            if (offset.get() == 0) return; // Lewati header CSV.
            String[] kolom = line.toString().split(",", -1);
            if (kolom.length != 7) {
                throw new IOException("Format CSV tidak sesuai pada offset " + offset);
            }
            if (kolom[3].isBlank()) return;
            double suhu = Double.parseDouble(kolom[3]);
            if (suhu == -999) return;
            context.write(new Text(kolom[2]), new IntWritable(suhu > 32 ? 1 : 0));
        }
    }

    public static class LocationReducer
            extends Reducer<Text, IntWritable, Text, Text> {
        @Override
        protected void reduce(Text lokasi, Iterable<IntWritable> nilai, Context context)
                throws IOException, InterruptedException {
            long valid = 0;
            long panas = 0;
            for (IntWritable pembacaan : nilai) {
                valid++;
                panas += pembacaan.get();
            }
            context.write(lokasi, new Text(valid + "\t" + panas));
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            throw new IllegalArgumentException("Isi argumen: file_CSV folder_output_baru");
        }
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        Job job = Job.getInstance(conf, "E4-Greenhouse-125103036");
        job.setJarByClass(GreenhouseMapReduce.class);
        job.setMapperClass(SensorMapper.class);
        job.setReducerClass(LocationReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(1);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
