package ua.shuliak.samsa.core.model

@JvmInline
value class GroupId(val value: String) {

    init {
        require(value.isNotBlank()) { "GroupId must not be blank" }
    }

    override fun toString(): String = value
}
