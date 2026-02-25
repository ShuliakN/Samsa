package ua.shuliak.samsa.core.model

@JvmInline
value class StaticMemberId(val value: String) {

    init {
        require(value.isNotBlank()) { "StaticMemberId must not be blank" }
    }

    override fun toString(): String = value
}
