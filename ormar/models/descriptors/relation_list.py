from __future__ import annotations

from typing import Any, cast

import ormar
from ormar.fields import BaseField
from ormar.models.descriptors.descriptors import RelationDescriptor
from ormar.relations.relation_proxy import RelationProxy


class ManyToManyDescriptor(RelationDescriptor):
    """
    Descriptor of a many to many relation, on both of its sides. The items an
    assignment (``post.tags = [tag]``) puts into the list are recorded as put
    there by hand, so ``save_related()`` writes their through rows, as after
    ``post.tags.append(tag)``.

    Example::

        post = await Post.objects.create(title="Hello")
        post.tags = [news]  # news is a stored Tag
        await post.save_related()  # -> 1, the through row of news is written
        await PostTag.objects.count()  # -> 1
    """

    def __set__(self, instance: ormar.Model, value: Any) -> None:
        """
        Assigns the relation and records the items it puts into the list,
        i.e. those not listed before the assignment.

        Example::

            post = await Post.objects.create(title="Hello")
            post.tags = [news, tech]  # both are recorded as added
            await post.save_related()  # -> 2, both through rows are written
            post.tags = [news, tech]  # listed already: nothing is recorded
            post._orm._relations["tags"].hand_edits  # -> None

        :param instance: owner of the relation
        :type instance: Model
        :param value: an item, a list of them, their dicts or keys
        :type value: Any
        """
        listed = self._items(instance=instance).live_models()
        super().__set__(instance=instance, value=value)
        self._items(instance=instance).note_assigned(listed_before=listed)

    def _items(self, instance: ormar.Model) -> RelationProxy:
        """
        Reads the list of the relation from the relations manager of the
        owner, not through the descriptor.

        Example::

            Post.__dict__["tags"]._items(instance=post) is post.tags  # -> True

        :param instance: owner of the relation
        :type instance: Model
        :return: the current list of the relation
        :rtype: RelationProxy
        """
        return cast(RelationProxy, instance._orm.get(self.name))


def relation_descriptor(name: str, field: BaseField) -> RelationDescriptor:
    """
    Picks the descriptor set on the model class for a relation field: many
    to many fields get ``ManyToManyDescriptor``, others ``RelationDescriptor``.

    Example::

        fields = Post.ormar_config.model_fields
        relation_descriptor(name="tags", field=fields["tags"])
        # -> ManyToManyDescriptor(name="tags")
        fields = Track.ormar_config.model_fields
        relation_descriptor(name="album", field=fields["album"])
        # -> RelationDescriptor(name="album")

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
