package org.unipop.rest.util;

import org.json.JSONObject;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class TemplateRequestTest {

    @Test
    public void joinsBaseUrlAndPathWithExactlyOneSlash() {
        assertEquals("http://es:9200/_bulk", TemplateRequest.url("http://es:9200/", "/_bulk"));
        assertEquals("http://es:9200/_bulk", TemplateRequest.url("http://es:9200", "/_bulk"));
        assertEquals("http://es:9200/_bulk", TemplateRequest.url("http://es:9200/", "_bulk"));
        assertEquals("http://es:9200/_bulk", TemplateRequest.url("http://es:9200", "_bulk"));
        assertEquals("/_bulk", TemplateRequest.url("", "/_bulk"));
    }

    /** The shipped REST config bulk-loads through resources/bulk.mustache; ES needs NDJSON. */
    @Test
    public void bulkBodyIsNewlineDelimitedJson() throws Exception {
        JSONObject conf = new JSONObject(Files.readString(Path.of("resources/configuration/basic/modern/modern.json")));
        TemplateHolder holder = new TemplateHolder(conf);

        List<Map<String, Object>> bulk = List.of(item("1", "marko"), item("2", "vadas"));
        String body = holder.getBulk().bodyTemplate.execute(Map.of("bulk", bulk));

        assertTrue("NDJSON body must end with a newline: " + body, body.endsWith("\n"));
        List<String> lines = body.lines().map(String::trim).filter(l -> !l.isEmpty()).toList();
        assertEquals("one action line + one document line per element: " + body, 4, lines.size());
        for (String line : lines) {
            new JSONObject(line); // every line must be a complete JSON object
        }
        assertEquals("marko", new JSONObject(lines.get(1)).getString("name"));
        assertEquals("2", new JSONObject(lines.get(2)).getJSONObject("index").getString("_id"));
    }

    private static Map<String, Object> item(String id, String name) {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("id", id);
        props.put("name", name);
        return Map.of(
                "url", Map.of("resource", "vertex", "id", id),
                "object", Map.of("prop", props.entrySet()));
    }
}
