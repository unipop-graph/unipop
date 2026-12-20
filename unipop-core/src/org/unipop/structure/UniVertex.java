package org.unipop.structure;

import org.apache.commons.lang3.NotImplementedException;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.HasContainer;
import org.apache.tinkerpop.gremlin.structure.*;
import org.apache.tinkerpop.gremlin.structure.util.ElementHelper;
import org.apache.tinkerpop.gremlin.structure.util.StringFactory;
import org.unipop.schema.element.ElementSchema;
import org.unipop.util.ConversionUtils;
import org.unipop.query.mutation.AddEdgeQuery;
import org.unipop.query.mutation.PropertyQuery;
import org.unipop.query.predicates.PredicatesHolder;
import org.unipop.query.predicates.PredicatesHolderFactory;
import org.unipop.query.search.SearchVertexQuery;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

public class UniVertex extends UniElement implements Vertex {

    protected Map<String, List<VertexProperty>> properties;

    public UniVertex(Map<String, Object> keyValues, ElementSchema schema, UniGraph graph) {
        super(keyValues, schema, graph);
        this.properties = new ConcurrentHashMap<>();
        keyValues.forEach((key, value) -> {
            List<VertexProperty> props;
            if (value instanceof Collection){
                props = ((Collection<Object>) value).stream().map(v -> new UniVertexProperty<>(this, key, v)).collect(Collectors.toList());
            }
            else{
                props = new ArrayList<>();
                props.add(new UniVertexProperty<>(this, key, value));
            }
            properties.put(key, props);
        });
    }

    @Override
    public Set<String> keys() {
        return properties.keySet();
    }

    @Override
    protected Map<String, Property> getPropertiesMap() {
        throw new NotImplementedException();
    }

    @Override
    public void removeProperty(Property property) {
        graph.readWrite();
        List<VertexProperty> props = this.properties.get(property.key());
        props.remove(props.indexOf(property));
        if (props.size() == 0)
            this.properties.remove(property.key());
        PropertyQuery<UniElement> propertyQuery = new PropertyQuery<>(this, property, PropertyQuery.Action.Remove, null);
        this.graph.getControllerManager().getControllers(PropertyQuery.PropertyController.class).forEach(controller ->
                controller.property(propertyQuery));
    }

    @Override
    protected String getDefaultLabel() {
        return Vertex.DEFAULT_LABEL;
    }

    @Override
    protected Property createProperty(String key, Object value) {
        return new UniVertexProperty<>(this, key, value);
    }

    @Override
    protected Property addPropertyLocal(String key, Object value) {
        ElementHelper.validateProperty(key, value);
        UniVertexProperty property = (UniVertexProperty) createProperty(key, value);
        List<VertexProperty> props = this.properties.containsKey(key) ? this.properties.get(key) : new ArrayList<VertexProperty>();
        props.add(property);
        if (props.size() == 1)
            properties.put(key, props);
        return property;
    }

    @Override
    public <V> VertexProperty<V> property(VertexProperty.Cardinality cardinality, String key, V value, final Object... keyValues) {
        ElementHelper.legalPropertyKeyValueArray(keyValues);
        if (keyValues != null && keyValues.length > 0) throw VertexProperty.Exceptions.metaPropertiesNotSupported();
        // A null value means removal; delegate before the single-cardinality local clear below, which
        // would otherwise drop the key from the in-memory map and hide it from the removal (leaving
        // the persisted column set).
        if (value == null)
            return this.property(key, value);
        if (cardinality.equals(VertexProperty.Cardinality.single))
            properties.remove(key);
        return this.property(key, value);
    }

    @Override
    public Iterator<Edge> edges(Direction direction, String... edgeLabels) {
        graph.readWrite();
        PredicatesHolder predicatesHolder = (edgeLabels.length == 0) ? PredicatesHolderFactory.empty() :
                PredicatesHolderFactory.predicate(new HasContainer(T.label.getAccessor(), P.within(edgeLabels)));

        SearchVertexQuery searchVertexQuery = new SearchVertexQuery(Edge.class, Arrays.asList(this), direction, predicatesHolder, -1, null, null, null, null);
        return graph.getControllerManager().getControllers(SearchVertexQuery.SearchVertexController.class).stream()
                .<Iterator<Edge>>map(controller -> controller.search(searchVertexQuery))
                .flatMap(ConversionUtils::asStream)
                .iterator();
    }

    @Override
    public Iterator<Vertex> vertices(Direction direction, String... edgeLabels) {
        Iterator<Edge> edges = this.edges(direction, edgeLabels);
        return ConversionUtils.asStream(edges).map(edge -> vertexToVertex(this, edge, direction)).iterator();
    }

    public static Vertex vertexToVertex(Vertex source, Edge edge, Direction direction) {
        switch (direction) {
            case OUT:
                return edge.inVertex();
            case IN:
                return edge.outVertex();
            case BOTH:
                Vertex outV = edge.outVertex();
                Vertex inV = edge.inVertex();
                if (outV.id().equals(inV.id()))
                    return outV; //points to self
                if (source.id().equals(inV.id()))
                    return outV;
                if (source.id().equals(outV.id()))
                    return inV;
            default:
                throw new IllegalArgumentException(direction.toString());
        }
    }

    @Override
    public <V> VertexProperty<V> property(String key, V value) {
        if (value == null) {
            // TinkerPop semantics: property(key, null) removes the property; the mutating step
            // still emits the element. Remove any existing values for this key (persisting NULL).
            if (this.properties.containsKey(key))
                new ArrayList<>(this.properties.get(key)).forEach(Property::remove);
            return VertexProperty.<V>empty();
        }

        graph.readWrite();
        UniVertexProperty vertexProperty = (UniVertexProperty) addPropertyLocal(key, value);
        PropertyQuery<UniVertex> propertyQuery = new PropertyQuery<UniVertex>(this, vertexProperty, PropertyQuery.Action.Add, null);
        graph.getControllerManager().getControllers(PropertyQuery.PropertyController.class).forEach(controller ->
                controller.property(propertyQuery));
        return vertexProperty;
    }

    @Override
    public <V> VertexProperty<V> property(final String key) {
        // A key can map to an empty list: a jsonb sub-key whose value is an empty array [] expands
        // to zero VertexProperty elements (see constructor). Treat that as no-value — matching
        // values()/PropertiesStep — instead of an unchecked get(0) (IndexOutOfBoundsException).
        List<VertexProperty> props = this.properties.get(key);
        if (props != null && !props.isEmpty())
            return (VertexProperty<V>) props.get(0);
        return VertexProperty.<V>empty();
    }

    @Override
    public Edge addEdge(final String label, final Vertex vertex, final Object... keyValues) {
        if (null == vertex) throw Graph.Exceptions.argumentCanNotBeNull("vertex");
        ElementHelper.legalPropertyKeyValueArray(keyValues);
        ElementHelper.validateLabel(label);
        graph.readWrite();
        Map<String, Object> stringObjectMap = ConversionUtils.asMap(keyValues);
        stringObjectMap.put(T.label.toString(), label);
        return graph.getControllerManager().getControllers(AddEdgeQuery.AddEdgeController.class).stream()
                .map(controller -> controller.addEdge(new AddEdgeQuery(this, vertex, new HashMap<>(stringObjectMap), null)))
                .filter(e -> e != null)
                .findFirst().get();
    }

    /**
     * Opened before the incident-edge read so the whole cascade — the SELECT and every DELETE it
     * produces — runs on one connection inside one transaction, making it all-or-nothing.
     *
     * Atomic is not the same as isolated, and this does not close the following race:
     *
     *   us: SELECT edges WHERE endpoint = X  ->  DELETE those edges  ->  DELETE X  ->  COMMIT
     *   them:                                        INSERT edge -> X, COMMIT
     *
     * A writer outside UniPop can insert an edge pointing at X after our SELECT. That edge did not
     * exist when we read, so there is no row to lock and nothing to conflict with: our transaction
     * commits correctly and completely, and the new edge is left dangling. Closing it needs
     * cooperation we do not have — a foreign key (impossible here: endpoints are plain text with no
     * FK, and a vertex source may be a VIEW, which cannot be an FK target) or SERIALIZABLE on the
     * other writer too (Postgres SSI only detects conflicts between transactions that are all
     * SERIALIZABLE). Until then the backstop is an external orphan sweep.
     */
    @Override
    public void remove() {
        graph.readWrite();
        edges(Direction.BOTH).forEachRemaining(Element::remove);
        super.remove();
    }

    @Override
    public String toString() {
        return StringFactory.vertexString(this);
    }

    @Override
    public <V> Iterator<VertexProperty<V>> properties(final String... propertyKeys) {
        if (propertyKeys.length == 0)
            return properties.values().stream().flatMap(l -> l.stream()).map(p -> ((VertexProperty<V>) p)).iterator();
        List<String> keys = Arrays.asList(propertyKeys);
        return properties.values().stream().flatMap(l -> l.stream()).map(p -> ((VertexProperty<V>) p)).filter(v -> keys.contains(v.key())).iterator();
    }

}