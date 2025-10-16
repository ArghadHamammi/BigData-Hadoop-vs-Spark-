package org.example;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

public class StockMapper extends Mapper<Object, Text, Text, Text> {

    private boolean isHeader = true; // لتحديد السطر الأول
    private final Text outputKey = new Text();
    private final Text outputValue = new Text();

    @Override
    protected void map(Object key, Text value, Context context) throws IOException, InterruptedException {
        // تخطي السطر الأول (رؤوس الأعمدة)
        if (isHeader) {
            isHeader = false;
            return;
        }

        // قراءة كل سطر من البيانات
        String line = value.toString();
        String[] fields = line.split(",");

        // تأكد من أن السطر يحتوي على الأعمدة المطلوبة
        if (fields.length >= 5) {
            try {
                String datetime = fields[0];
                double high = Double.parseDouble(fields[2]);
                double low = Double.parseDouble(fields[3]);
                double close = Double.parseDouble(fields[4]);

                // حساب avg_price
                double avgPrice = (high + low + close) / 3;

                // حساب volume
                double volume = avgPrice * (high - low);

                // تحديد القيم للإخراج
                outputKey.set(datetime);
                outputValue.set(fields[1] + "," + high + "," + low + "," + close + "," + fields[5] + "," + avgPrice + "," + volume);

                // كتابة النتيجة
                context.write(outputKey, outputValue);

            } catch (NumberFormatException e) {
                // تجاوز السطور غير الصالحة
                System.err.println("Invalid data: " + line);
            }
        }
    }
}
