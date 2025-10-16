package org.example;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class StockAnalysis {

    public static void main(String[] args) throws Exception {
        // إعداد Hadoop job
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Stock Analysis");

        job.setJarByClass(StockAnalysis.class);
        job.setMapperClass(StockMapper.class);
        job.setReducerClass(StockReducer.class);

        // تحديد نوع البيانات التي سيتم إخراجها
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // تعيين مسار الإدخال والإخراج
        FileInputFormat.addInputPath(job, new Path(args[0]));  // المدخلات
        FileOutputFormat.setOutputPath(job, new Path(args[1])); // الإخراج

        // تنفيذ الجوب
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
