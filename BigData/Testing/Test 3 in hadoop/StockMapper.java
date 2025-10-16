package org.example;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

public class StockMapper extends Mapper<LongWritable, Text, Text, Text> {
    private long recordCount = 0; // عدد السجلات قبل التوسعة
    private long expandedRecordCount = 0; // عدد السجلات بعد التوسعة
    private long startTime;
    private long endTime;

    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        // تسجيل الوقت قبل بدء عملية التوسعة وحساب الأعمدة
        startTime = System.currentTimeMillis();
    }

    @Override
    protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString();
        String[] fields = line.split(",");

        if (fields.length >= 5 && !fields[0].equals("Datetime")) { // تخطي الصف الأول
            recordCount++; // زيادة عداد السجلات الأصلية

            String datetime = fields[0];
            double high = Double.parseDouble(fields[2]);
            double low = Double.parseDouble(fields[3]);
            double close = Double.parseDouble(fields[4]);

            // حساب avg_price
            double avgPrice = (high + low + close) / 3;

            // حساب volume
            double volume = avgPrice * (high - low);

            // تكرار البيانات 10 مرات (يمكن زيادة هذا الرقم حسب الحاجة)
            for (int i = 0; i < 10; i++) {
                expandedRecordCount++; // زيادة عداد السجلات الموسعة

                // إنشاء القيم للإخراج
                String outputValue = String.join(",", fields[1], fields[2], fields[3], fields[4], String.valueOf(avgPrice), String.valueOf(volume));
                context.write(new Text(datetime), new Text(outputValue));
            }
        }
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        // تسجيل الوقت بعد انتهاء عملية التوسعة وحساب الأعمدة
        endTime = System.currentTimeMillis();
        long duration = endTime - startTime;

        // طباعة إحصائيات السجلات والزمن
        System.out.println("Original Record Count: " + recordCount);
        System.out.println("Expanded Record Count: " + expandedRecordCount);
        System.out.println("Time taken for expansion and column calculation: " + duration + " ms");
    }
}
