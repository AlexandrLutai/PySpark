from pyspark.sql import DataFrame

def get_product_category_pairs(products_df: DataFrame, categories_df: DataFrame, product_category_df: DataFrame) -> DataFrame:
    """
    Возвращает датафрейм с парами (имя продукта, имя категории) и продуктами без категорий (категория = None).
    
    Args:
        products_df: датафрейм с продуктами (поля: id, name)
        categories_df: датафрейм с категориями (поля: id, name)  
        product_category_df: датафрейм со связями (поля: product_id, category_id)
    
    Returns:
        DataFrame с полями: product_name, category_name
    """
    if not all([products_df, categories_df, product_category_df]):
        raise ValueError("Все датафреймы должны быть не None")
    
    # Используем алиасы для избежания конфликтов имен колонок
    products = products_df.alias("p")
    categories = categories_df.alias("c") 
    relations = product_category_df.alias("r")
    
    return (products
            .join(relations, products.id == relations.product_id, "left")
            .join(categories, relations.category_id == categories.id, "left")
            .select(products.name.alias("product_name"), 
                   categories.name.alias("category_name")))