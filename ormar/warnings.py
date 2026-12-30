class OrmarAnnotationNullabilityWarning(UserWarning):
    """Warns that the annotation of a model field disagrees with its
    nullability: ``Optional`` on a NOT NULL field, or a bare type on a nullable
    one. The nullability comes from the field parameters, not the annotation.

    Example::

        class Album(ormar.Model):
            ormar_config = base_ormar_config.copy()

            id: int = ormar.Integer(primary_key=True)
            name: str = ormar.String(max_length=100, nullable=True)


        # OrmarAnnotationNullabilityWarning: Model Album: annotations disagree
        # with the fields: name is nullable. Change the annotation, or pass
        # nullable= to the field (sql_nullable= sets the column only).

        warnings.filterwarnings(
            "ignore", category=ormar.OrmarAnnotationNullabilityWarning
        )
        # models defined after this emit no warning
    """
