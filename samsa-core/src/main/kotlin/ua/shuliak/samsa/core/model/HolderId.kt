package ua.shuliak.samsa.core.model

@JvmInline
value class HolderId(val value: String) {

    init {
        require(value.isNotBlank()) { "HolderId must not be blank" }
    }

    override fun toString(): String = value
}
