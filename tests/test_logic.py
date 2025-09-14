import unittest
from pyspark.sql import SparkSession
from main.logic import get_product_category_pairs
from main.schemas import product_schema, categories_schema, product_category_schema


class TestGetProductCategoryPairs(unittest.TestCase):
    
    @classmethod
    def setUpClass(cls):
        """Создание SparkSession для тестов."""
        cls.spark = SparkSession.builder \
            .appName("test_product_category") \
            .master("local[*]") \
            .getOrCreate()
    
    @classmethod
    def tearDownClass(cls):
        """Остановка SparkSession после тестов."""
        cls.spark.stop()
    
    def test_products_with_categories(self):
        """Тест: продукты с категориями возвращают правильные пары."""
        products_data = [(1, "Laptop"), (2, "Mouse"), (3, "Keyboard")]
        categories_data = [(1, "Electronics"), (2, "Accessories")]
        relations_data = [(1, 1), (2, 2), (3, 2)]  
        
        products_df = self.spark.createDataFrame(products_data, product_schema)
        categories_df = self.spark.createDataFrame(categories_data, categories_schema)
        relations_df = self.spark.createDataFrame(relations_data, product_category_schema)
        
        result = get_product_category_pairs(products_df, categories_df, relations_df)
        result_list = result.collect()
        
        self.assertEqual(len(result_list), 3)
        pairs = [(row.product_name, row.category_name) for row in result_list]
        self.assertIn(("Laptop", "Electronics"), pairs)
        self.assertIn(("Mouse", "Accessories"), pairs)
        self.assertIn(("Keyboard", "Accessories"), pairs)
    
    def test_products_without_categories(self):
        """Тест: продукты без категорий возвращаются с category_name = None."""
        products_data = [(1, "Laptop"), (2, "Mouse")]
        categories_data = [(1, "Electronics")]
        relations_data = [(1, 1)] 
        
        products_df = self.spark.createDataFrame(products_data, product_schema)
        categories_df = self.spark.createDataFrame(categories_data, categories_schema)
        relations_df = self.spark.createDataFrame(relations_data, product_category_schema)
        
        result = get_product_category_pairs(products_df, categories_df, relations_df)
        result_list = result.collect()
        
        self.assertEqual(len(result_list), 2)
        
        mouse_row = next((row for row in result_list if row.product_name == "Mouse"), None)
        self.assertIsNotNone(mouse_row)
        self.assertIsNone(mouse_row.category_name)
        
        laptop_row = next((row for row in result_list if row.product_name == "Laptop"), None)
        self.assertIsNotNone(laptop_row)
        self.assertEqual(laptop_row.category_name, "Electronics")
    
    def test_product_multiple_categories(self):
        """Тест: продукт с несколькими категориями возвращает несколько строк."""
        products_data = [(1, "Smartphone")]
        categories_data = [(1, "Electronics"), (2, "Mobile")]
        relations_data = [(1, 1), (1, 2)]  # Smartphone в двух категориях
        
        products_df = self.spark.createDataFrame(products_data, product_schema)
        categories_df = self.spark.createDataFrame(categories_data, categories_schema)
        relations_df = self.spark.createDataFrame(relations_data, product_category_schema)
        
        result = get_product_category_pairs(products_df, categories_df, relations_df)
        result_list = result.collect()
        
        self.assertEqual(len(result_list), 2)
        smartphone_categories = [row.category_name for row in result_list if row.product_name == "Smartphone"]
        self.assertIn("Electronics", smartphone_categories)
        self.assertIn("Mobile", smartphone_categories)
    
    def test_empty_dataframes(self):
        """Тест: пустые датафреймы возвращают пустой результат."""
        products_df = self.spark.createDataFrame([], product_schema)
        categories_df = self.spark.createDataFrame([], categories_schema)
        relations_df = self.spark.createDataFrame([], product_category_schema)
        
        result = get_product_category_pairs(products_df, categories_df, relations_df)
        self.assertEqual(result.count(), 0)
    
    def test_none_dataframes_raises_error(self):
        """Тест: передача None вместо датафрейма вызывает ошибку."""
        products_df = self.spark.createDataFrame([(1, "Test")], product_schema)
        
        with self.assertRaises(ValueError):
            get_product_category_pairs(None, products_df, products_df)
        
        with self.assertRaises(ValueError):
            get_product_category_pairs(products_df, None, products_df)
        
        with self.assertRaises(ValueError):
            get_product_category_pairs(products_df, products_df, None)


if __name__ == "__main__":
    unittest.main()
