package org.example;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public class StockReducer extends Reducer<Text, Text, Text, Text> {
    private long startTime;
    private long endTime;

    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        // تسجيل الوقت قبل بدء عملية الحفظ
        startTime = System.currentTimeMillis();
    }

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
        for (Text value : values) {
            context.write(key, value); // يقوم بإرسال جميع القيم بنفس الـ key
        }
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        // تسجيل الوقت بعد انتهاء عملية الحفظ
        endTime = System.currentTimeMillis();
        long duration = endTime - startTime;

        // طباعة زمن الحفظ النهائي
        System.out.println("Time taken to save the output: " + duration + " ms");
    }
}
