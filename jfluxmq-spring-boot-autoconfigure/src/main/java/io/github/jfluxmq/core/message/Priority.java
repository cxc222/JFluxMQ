package io.github.jfluxmq.core.message;

/**
 * 消息优先级。
 *
 * <p>消费端按 HIGH → NORMAL → LOW 顺序 XREADGROUP 轮询对应的 Redis Stream，
 * 高优先级 Stream 有消息时会优先消费，Stream key 规则：
 * <ul>
 *   <li>HIGH   → {@code {prefix}{topic}:HIGH}</li>
 *   <li>NORMAL → {@code {prefix}{topic}}（与无优先级时的原始 key 一致，向后兼容）</li>
 *   <li>LOW    → {@code {prefix}{topic}:LOW}</li>
 * </ul>
 */
public enum Priority {

    HIGH(1),
    NORMAL(5),
    LOW(10);

    private final int level;

    Priority(int level) {
        this.level = level;
    }

    public int getLevel() {
        return level;
    }

    /** 消费端轮询顺序（从高到低）。 */
    public static final Priority[] ORDERED = {HIGH, NORMAL, LOW};
}
