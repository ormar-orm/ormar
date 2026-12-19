from typing import TYPE_CHECKING, Any, cast

from ormar.models.descriptors.descriptors import RelationDescriptor

if TYPE_CHECKING:  # pragma: no cover
    from ormar import Model
    from ormar.fields import BaseField
    from ormar.relations.relation_proxy import RelationProxy


class ManyToManyDescriptor(RelationDescriptor):
    """
    Descriptor of a many to many relation, on both of its sides. The items an
    assignment (``post.tags = [tag]``) puts into the list are recorded as put
    there by hand, so ``save_related()`` writes their through rows, as after
    ``post.tags.append(tag)``.
    """

    def __set__(self, instance: "Model", value: Any) -> None:
        """
        Assigns the relation and records the items it puts into the list.

        :param instance: owner of the relation
        :type instance: Model
        :param value: an item, a list of them, their dicts or keys
        :type value: Any
        """
        listed = self._items(instance=instance).live_models()
        super().__set__(instance=instance, value=value)
        self._items(instance=instance).note_assigned(listed_before=listed)

    def _items(self, instance: "Model") -> "RelationProxy":
        """
        :param instance: owner of the relation
        :type instance: Model
        :return: the current list of the relation
        :rtype: RelationProxy
        """
        return cast("RelationProxy", instance._orm.get(self.name))


def relation_descriptor(name: str, field: "BaseField") -> RelationDescriptor:
    """
    :param name: name of the relation field
    :type name: str
    :param field: the relation field
    :type field: BaseField
    :return: the descriptor of the relation: a many to many one records the
        items an assignment puts into its list
    :rtype: RelationDescriptor
    """
    if field.is_multi:
        return ManyToManyDescriptor(name=name)
    return RelationDescriptor(name=name)
