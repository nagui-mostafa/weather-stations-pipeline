package org.example;

import java.util.HashMap;
import java.util.Map;

import static spark.Spark.*;
import com.google.gson.Gson;


public class BitCaskApi {
    public static void main(String[] args) throws Exception {
        BitCaskStore store = new BitCaskStore("bitcask-data");

        port(4567);
        put("bitcask/store/:key", (req, res) -> {
            String key = req.params(":key");
            String value = req.body();
            store.put(key, value);
            return "Stored key: " + key;
        });

        get("/bitcask/store/:key", (req, res) -> {
            String key = req.params(":key");
            System.out.println(key);
            String value = store.get(key);
            if (value == null) {
                res.status(404);
                return "Key not found";
            }
            return value;
        });

        get("/bitcask/all", (req, res) -> {
            res.type("application/json");

            Map<String, FilePosition> indexSnapshot = store.getIndexSnapshot();

            Map<String, String> allData = new HashMap<>();
            for (String key : indexSnapshot.keySet()) {
                String value = store.get(key);
                if (value != null) {
                    allData.put(key, value);
                }
            }
            Gson gson = new Gson();
            return gson.toJson(allData);
        });
    }
}
