package org.unipop.rest.util;

import kong.unirest.core.Unirest;
import kong.unirest.core.HttpRequest;
import kong.unirest.core.GetRequest;
import kong.unirest.core.HttpRequestWithBody;
import com.samskivert.mustache.Template;

import java.util.List;
import java.util.Map;

/**
 * Created by sbarzilay on 11/12/16.
 */
public class TemplateRequest {
    protected String method;
    protected Template urlTemplate;
    protected Template bodyTemplate;
    protected String field;

    public TemplateRequest(String method, Template urlTemplate, Template bodyTemplate) {
        this(method, urlTemplate, bodyTemplate, null);
    }

    public TemplateRequest(String method, Template urlTemplate, Template bodyTemplate, String field) {
        this.method = method;
        this.urlTemplate = urlTemplate;
        this.bodyTemplate = bodyTemplate;
        this.field = field;
    }

    public HttpRequest<?> execute(String baseUrl, Object urlMap, Object bodyMap){
        switch (method.toUpperCase()){
            case "GET":
                return executeGet(baseUrl, urlMap, bodyMap);
            case "POST":
                return executePost(baseUrl, urlMap, bodyMap);
            case "PUT":
                return executePut(baseUrl, urlMap, bodyMap);
            case "PATCH":
                return executePatch(baseUrl, urlMap, bodyMap);
            case "DELETE":
                return executeDelete(baseUrl, urlMap, bodyMap);
            default:
                throw new RuntimeException("Method: " + method + " not supported");
        }
    }

    public boolean exists(){
        return urlTemplate != null;
    }

    private HttpRequest<?> executeDelete(String baseUrl, Object urlMap, Object bodyMap) {
        HttpRequestWithBody delete = Unirest.delete(url(baseUrl, urlTemplate.execute(urlMap)));
        if (bodyTemplate != null)
            return delete.body(bodyTemplate.execute(bodyMap));
        return delete;
    }

    private HttpRequest<?> executePatch(String baseUrl, Object urlMap, Object bodyMap) {
        return Unirest.patch(url(baseUrl, urlTemplate.execute(urlMap))).body(bodyTemplate.execute(bodyMap));
    }

    private HttpRequest<?> executePut(String baseUrl, Object urlMap, Object bodyMap) {
        return Unirest.put(url(baseUrl, urlTemplate.execute(urlMap))).header("Content-type", "application/json").body(bodyTemplate.execute(bodyMap));
    }

    private HttpRequest<?> executePost(String baseUrl, Object urlMap, Object bodyMap) {
        return Unirest.post(url(baseUrl, urlTemplate.execute(urlMap))).header("Content-type", "application/json").body(bodyTemplate.execute(bodyMap));
    }

    private HttpRequest<?> executeGet(String baseUrl, Object urlMap, Object bodyMap) {
        GetRequest getRequest = Unirest.get(url(baseUrl, urlTemplate.execute(urlMap)));
        Map<String, Object> map = (Map<String, Object>) bodyMap;
        if (field == null || !map.containsKey("predicates"))
            return getRequest;
        return getRequest
                .queryString(field,
                        bodyTemplate.execute(bodyMap).replace("\n", "").replace("\r", "").replace("\t", ""));
    }

    /** Join base URL and path with exactly one '/': a configured baseUrl ending in '/' plus a template
     *  url starting with '/' produced "//path", which Elasticsearch 9 no longer routes (no handler found). */
    static String url(String baseUrl, String path) {
        if (baseUrl == null || baseUrl.isEmpty()) return path;
        if (path == null || path.isEmpty()) return baseUrl;
        boolean baseSlash = baseUrl.endsWith("/"), pathSlash = path.startsWith("/");
        if (baseSlash && pathSlash) return baseUrl + path.substring(1);
        if (!baseSlash && !pathSlash) return baseUrl + "/" + path;
        return baseUrl + path;
    }
}
