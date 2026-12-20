package org.unipop.rest;

import kong.unirest.core.HttpRequest;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.unipop.query.search.DeferredVertexQuery;
import org.unipop.schema.element.VertexSchema;

/**
 * A schema that represents a vertex in a rest data source.
 */
public interface RestVertexSchema extends RestSchema<Vertex>, VertexSchema{
    /**
     * Converts a Deferred vertex query to a HTTP request
     * @param query The deferred vertex query
     * @return A HTTP request
     */
    HttpRequest<?> getSearch(DeferredVertexQuery query);
}
