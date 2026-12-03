
package io.github.aandreakis.dblog.tap.generated;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyDescription;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.annotation.JsonValue;


/**
 * TapDisplaced
 * <p>
 * Best-effort terminal notice emitted out of band when a newer subscriber displaces the active reader. seq is null.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "v",
    "seq",
    "ts",
    "run_id",
    "source_id",
    "kind",
    "reason"
})
public class TapDisplaced {

    /**
     * Tap schema version, always 1.
     * (Required)
     * 
     */
    @JsonProperty("v")
    @JsonPropertyDescription("Tap schema version, always 1.")
    private Long v;
    /**
     * Null on tap.displaced because the event is emitted out of band.
     * 
     */
    @JsonProperty("seq")
    @JsonPropertyDescription("Null on tap.displaced because the event is emitted out of band.")
    private Object seq;
    /**
     * ISO-8601 UTC timestamp with microsecond resolution.
     * (Required)
     * 
     */
    @JsonProperty("ts")
    @JsonPropertyDescription("ISO-8601 UTC timestamp with microsecond resolution.")
    private Instant ts;
    /**
     * DBLog runtime run identifier.
     * (Required)
     * 
     */
    @JsonProperty("run_id")
    @JsonPropertyDescription("DBLog runtime run identifier.")
    private String runId;
    /**
     * Configured dblog.source.id.
     * (Required)
     * 
     */
    @JsonProperty("source_id")
    @JsonPropertyDescription("Configured dblog.source.id.")
    private String sourceId;
    /**
     * 
     * (Required)
     * 
     */
    @JsonProperty("kind")
    private TapDisplaced.Kind kind;
    /**
     * Human-readable displacement reason.
     * (Required)
     * 
     */
    @JsonProperty("reason")
    @JsonPropertyDescription("Human-readable displacement reason.")
    private String reason;

    /**
     * No args constructor for use in serialization
     * 
     */
    public TapDisplaced() {
    }

    /**
     * 
     * @param sourceId
     *     Configured dblog.source.id.
     * @param reason
     *     Human-readable displacement reason.
     * @param v
     *     Tap schema version, always 1.
     * @param runId
     *     DBLog runtime run identifier.
     * @param ts
     *     ISO-8601 UTC timestamp with microsecond resolution.
     */
    public TapDisplaced(Long v, Instant ts, String runId, String sourceId, TapDisplaced.Kind kind, String reason) {
        super();
        this.v = v;
        this.ts = ts;
        this.runId = runId;
        this.sourceId = sourceId;
        this.kind = kind;
        this.reason = reason;
    }

    public static TapDisplaced.TapDisplacedBuilderBase builder() {
        return new TapDisplaced.TapDisplacedBuilder();
    }

    /**
     * Tap schema version, always 1.
     * (Required)
     * 
     */
    @JsonProperty("v")
    public Long getV() {
        return v;
    }

    /**
     * Tap schema version, always 1.
     * (Required)
     * 
     */
    @JsonProperty("v")
    public void setV(Long v) {
        this.v = v;
    }

    /**
     * Null on tap.displaced because the event is emitted out of band.
     * 
     */
    @JsonProperty("seq")
    public Object getSeq() {
        return seq;
    }

    /**
     * Null on tap.displaced because the event is emitted out of band.
     * 
     */
    @JsonProperty("seq")
    public void setSeq(Object seq) {
        this.seq = seq;
    }

    /**
     * ISO-8601 UTC timestamp with microsecond resolution.
     * (Required)
     * 
     */
    @JsonProperty("ts")
    public Instant getTs() {
        return ts;
    }

    /**
     * ISO-8601 UTC timestamp with microsecond resolution.
     * (Required)
     * 
     */
    @JsonProperty("ts")
    public void setTs(Instant ts) {
        this.ts = ts;
    }

    /**
     * DBLog runtime run identifier.
     * (Required)
     * 
     */
    @JsonProperty("run_id")
    public String getRunId() {
        return runId;
    }

    /**
     * DBLog runtime run identifier.
     * (Required)
     * 
     */
    @JsonProperty("run_id")
    public void setRunId(String runId) {
        this.runId = runId;
    }

    /**
     * Configured dblog.source.id.
     * (Required)
     * 
     */
    @JsonProperty("source_id")
    public String getSourceId() {
        return sourceId;
    }

    /**
     * Configured dblog.source.id.
     * (Required)
     * 
     */
    @JsonProperty("source_id")
    public void setSourceId(String sourceId) {
        this.sourceId = sourceId;
    }

    /**
     * 
     * (Required)
     * 
     */
    @JsonProperty("kind")
    public TapDisplaced.Kind getKind() {
        return kind;
    }

    /**
     * 
     * (Required)
     * 
     */
    @JsonProperty("kind")
    public void setKind(TapDisplaced.Kind kind) {
        this.kind = kind;
    }

    /**
     * Human-readable displacement reason.
     * (Required)
     * 
     */
    @JsonProperty("reason")
    public String getReason() {
        return reason;
    }

    /**
     * Human-readable displacement reason.
     * (Required)
     * 
     */
    @JsonProperty("reason")
    public void setReason(String reason) {
        this.reason = reason;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(TapDisplaced.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("v");
        sb.append('=');
        sb.append(((this.v == null)?"<null>":this.v));
        sb.append(',');
        sb.append("seq");
        sb.append('=');
        sb.append(((this.seq == null)?"<null>":this.seq));
        sb.append(',');
        sb.append("ts");
        sb.append('=');
        sb.append(((this.ts == null)?"<null>":this.ts));
        sb.append(',');
        sb.append("runId");
        sb.append('=');
        sb.append(((this.runId == null)?"<null>":this.runId));
        sb.append(',');
        sb.append("sourceId");
        sb.append('=');
        sb.append(((this.sourceId == null)?"<null>":this.sourceId));
        sb.append(',');
        sb.append("kind");
        sb.append('=');
        sb.append(((this.kind == null)?"<null>":this.kind));
        sb.append(',');
        sb.append("reason");
        sb.append('=');
        sb.append(((this.reason == null)?"<null>":this.reason));
        sb.append(',');
        if (sb.charAt((sb.length()- 1)) == ',') {
            sb.setCharAt((sb.length()- 1), ']');
        } else {
            sb.append(']');
        }
        return sb.toString();
    }

    @Override
    public int hashCode() {
        int result = 1;
        result = ((result* 31)+((this.sourceId == null)? 0 :this.sourceId.hashCode()));
        result = ((result* 31)+((this.reason == null)? 0 :this.reason.hashCode()));
        result = ((result* 31)+((this.v == null)? 0 :this.v.hashCode()));
        result = ((result* 31)+((this.kind == null)? 0 :this.kind.hashCode()));
        result = ((result* 31)+((this.runId == null)? 0 :this.runId.hashCode()));
        result = ((result* 31)+((this.seq == null)? 0 :this.seq.hashCode()));
        result = ((result* 31)+((this.ts == null)? 0 :this.ts.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof TapDisplaced) == false) {
            return false;
        }
        TapDisplaced rhs = ((TapDisplaced) other);
        return ((((((((this.sourceId == rhs.sourceId)||((this.sourceId!= null)&&this.sourceId.equals(rhs.sourceId)))&&((this.reason == rhs.reason)||((this.reason!= null)&&this.reason.equals(rhs.reason))))&&((this.v == rhs.v)||((this.v!= null)&&this.v.equals(rhs.v))))&&((this.kind == rhs.kind)||((this.kind!= null)&&this.kind.equals(rhs.kind))))&&((this.runId == rhs.runId)||((this.runId!= null)&&this.runId.equals(rhs.runId))))&&((this.seq == rhs.seq)||((this.seq!= null)&&this.seq.equals(rhs.seq))))&&((this.ts == rhs.ts)||((this.ts!= null)&&this.ts.equals(rhs.ts))));
    }

    public enum Kind {

        TAP_DISPLACED("tap.displaced");
        private final String value;
        private final static Map<String, TapDisplaced.Kind> CONSTANTS = new HashMap<String, TapDisplaced.Kind>();

        static {
            for (TapDisplaced.Kind c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        Kind(String value) {
            this.value = value;
        }

        @Override
        public String toString() {
            return this.value;
        }

        @JsonValue
        public String value() {
            return this.value;
        }

        @JsonCreator
        public static TapDisplaced.Kind fromValue(String value) {
            TapDisplaced.Kind constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }

    public static class TapDisplacedBuilder
        extends TapDisplaced.TapDisplacedBuilderBase<TapDisplaced>
    {


        public TapDisplacedBuilder() {
            super();
        }

        public TapDisplacedBuilder(Long v, Instant ts, String runId, String sourceId, TapDisplaced.Kind kind, String reason) {
            super(v, ts, runId, sourceId, kind, reason);
        }

    }

    public static abstract class TapDisplacedBuilderBase<T extends TapDisplaced >{

        protected T instance;

        @SuppressWarnings("unchecked")
        public TapDisplacedBuilderBase() {
            // Skip initialization when called from subclass
            if (this.getClass().equals(TapDisplaced.TapDisplacedBuilder.class)) {
                this.instance = ((T) new TapDisplaced());
            }
        }

        @SuppressWarnings("unchecked")
        public TapDisplacedBuilderBase(Long v, Instant ts, String runId, String sourceId, TapDisplaced.Kind kind, String reason) {
            // Skip initialization when called from subclass
            if (this.getClass().equals(TapDisplaced.TapDisplacedBuilder.class)) {
                this.instance = ((T) new TapDisplaced(v, ts, runId, sourceId, kind, reason));
            }
        }

        public T build() {
            T result;
            result = this.instance;
            this.instance = null;
            return result;
        }

        public TapDisplaced.TapDisplacedBuilderBase withV(Long v) {
            ((TapDisplaced) this.instance).v = v;
            return this;
        }

        public TapDisplaced.TapDisplacedBuilderBase withSeq(Object seq) {
            ((TapDisplaced) this.instance).seq = seq;
            return this;
        }

        public TapDisplaced.TapDisplacedBuilderBase withTs(Instant ts) {
            ((TapDisplaced) this.instance).ts = ts;
            return this;
        }

        public TapDisplaced.TapDisplacedBuilderBase withRunId(String runId) {
            ((TapDisplaced) this.instance).runId = runId;
            return this;
        }

        public TapDisplaced.TapDisplacedBuilderBase withSourceId(String sourceId) {
            ((TapDisplaced) this.instance).sourceId = sourceId;
            return this;
        }

        public TapDisplaced.TapDisplacedBuilderBase withKind(TapDisplaced.Kind kind) {
            ((TapDisplaced) this.instance).kind = kind;
            return this;
        }

        public TapDisplaced.TapDisplacedBuilderBase withReason(String reason) {
            ((TapDisplaced) this.instance).reason = reason;
            return this;
        }

    }

}
