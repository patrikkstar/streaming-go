from data import catalog
import sys

cat = catalog(sys.argv[1])
for t in ['hw.silver','hw.bronze']:
    tab = cat.load_table(t)
    print(t,[f.name for f in tab.schema().fields])
    if t=='hw.silver':
        print('Rows:',len(tab.scan(selected_fields=('name',)).to_arrow()))
print('Existing answers:',cat.table_exists('hw.answers'))
