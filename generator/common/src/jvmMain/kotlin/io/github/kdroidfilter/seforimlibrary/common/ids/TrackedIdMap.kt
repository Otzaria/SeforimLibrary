package io.github.kdroidfilter.seforimlibrary.common.ids

import io.github.kdroidfilter.seforimlibrary.common.buildstate.FamilyDelta
import java.util.Collections
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

/**
 * One id family of [InMemoryIdAllocator]. Every mutation goes through here, so the
 * keys it records are exactly those whose id may differ from the loaded state.
 */
internal class TrackedIdMap<K : Any>(initial: Map<K, Long>, track: Boolean) {
    private val map = ConcurrentHashMap<K, Long>().apply { putAll(initial) }

    // Null when untracked or past [limit]; the family is then written whole.
    @Volatile
    private var touched: MutableSet<K>? = if (track) ConcurrentHashMap.newKeySet() else null
    private val touchedCount = AtomicInteger()
    private val limit = maxOf(initial.size / 4, MIN_TRACKING_LIMIT)

    val keys: Set<K> get() = Collections.unmodifiableSet(map.keys)
    val values: Collection<Long> get() = Collections.unmodifiableCollection(map.values)
    val size: Int get() = map.size

    operator fun get(key: K): Long? = map[key]

    fun containsKey(key: K): Boolean = map.containsKey(key)

    fun toMap(): Map<K, Long> = map.toMap()

    fun computeIfAbsent(key: K, fresh: () -> Long): Long =
        map.computeIfAbsent(key) {
            touch(key)
            fresh()
        }

    fun put(key: K, id: Long): Long? {
        touch(key)
        return map.put(key, id)
    }

    fun putIfAbsent(key: K, id: Long): Long? {
        touch(key)
        return map.putIfAbsent(key, id)
    }

    fun remove(key: K): Long? {
        touch(key)
        return map.remove(key)
    }

    fun remove(key: K, id: Long): Boolean {
        touch(key)
        return map.remove(key, id)
    }

    /** Removes every entry matching [predicate] and returns how many it removed. */
    fun removeIf(predicate: (K, Long) -> Boolean): Int {
        var count = 0
        val it = map.entries.iterator()
        while (it.hasNext()) {
            val e = it.next()
            if (predicate(e.key, e.value)) {
                touch(e.key)
                it.remove()
                count++
            }
        }
        return count
    }

    private fun touch(key: K) {
        val set = touched ?: return
        if (set.add(key) && touchedCount.incrementAndGet() > limit) touched = null
    }

    /** The change since load, keys in [order] so the written file does not depend on thread timing. */
    fun delta(order: Comparator<K>): FamilyDelta<K> {
        val set = touched ?: return FamilyDelta(Collections.unmodifiableMap(map), emptyMap())
        return FamilyDelta(null, set.sortedWith(order).associateWithTo(LinkedHashMap()) { map[it] })
    }

    private companion object {
        // Past a quarter of the family (and this floor) a whole-table write is cheaper than the key set.
        const val MIN_TRACKING_LIMIT = 1 shl 16
    }
}
