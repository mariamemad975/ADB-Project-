# Output:

Testing Correctness:  

Starting tests:  
Vectorized SELECT passed  

Join Correctness passed  
All tests passed  

---
Running Benchmarks:
1) Vectorized SELECT Benchmark:  
Measured Execution Time: 0.000761s  

2) Join Algorithm Comparison (Estimated vs Measured):  
Algorithm | Est. Cost | Measured Time | Correctness  
----------|------------|---------------|------------  
NL Join   | 1000000    | 0.045519s      | Correct  
Hash Join | 2000       | 0.000346s      | Correct  

3) Optimizer Plan Selection  
 EXECUTION PLAN:   
Scan(orders) +   
Scan(products) ───> Hash Join  
Est. Cost: 2000   

---
TPC-H:

Loading TPC-H Subset:  

TPC-H Test:  

 EXECUTION PLAN:   
Scan(orders) +   
Scan(customer) ───> Hash Join  
Est. Cost: 7  

TPC-H Query Result: Found 2 orders for the customer.  
Measured Execution Time: 0.000124s  
TPC-H Subset query correct  