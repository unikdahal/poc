package np.abhyas

import android.content.Context
import android.graphics.Typeface
import android.view.Gravity
import android.view.View
import android.view.inputmethod.EditorInfo
import android.view.inputmethod.InputMethodManager
import android.widget.EditText
import android.widget.LinearLayout
import androidx.core.widget.doAfterTextChanged
import java.text.Normalizer

private val accents=Regex("\\p{M}+")
private fun String.foldSearch()=Normalizer.normalize(lowercase(),Normalizer.Form.NFD).replace(accents,"")

internal class QuestionIndex(bank:Bank) {
    private val topics=bank.topics.mapValues{(_,t)->with(t.workshop){
        "${t.title} ${t.guide.name} ${t.guide.body} $name $prompt $solution $trap".foldSearch()
    }}
    private val cards=bank.cards.associateWith{c->
        "${c.id} ${c.stem} ${c.note} ${c.figure} ${c.answers[0].text} ${c.answers[0].why}".foldSearch()
    }
    fun find(term:String,notes:Map<String,String>):Pair<List<String>,List<Card>> {
        val query=term.trim().foldSearch()
        val parts=query.split(Regex("\\s+"))
        val exactSection=query in topics
        val sections=topics.filter{(key,t)-> if(exactSection)key==query else parts.all{it in t}}.keys
        val matches=cards.filter{(c,entry)->
            c.topic in sections || (!exactSection && parts.all{it in entry || notes[c.id]?.foldSearch()?.contains(it)==true})
        }.keys.sortedBy { c->when {
            c.id==query->0
            query in c.answers[0].text.foldSearch()->1
            query in c.stem.foldSearch()->2
            else->3
        }}
        return sections.toList() to matches
    }
}

internal fun MainActivity.findQuestions() {
    var value=""
    var count=15
    var focus=true
    open {
        heading("Search the bank","Find a concept")
        lateinit var field:EditText
        body.box(true,colors.surface,colors.line,pad=4,gap=14) {
            space(9);icon(15,colors.soft,20);space(9)
            field=EditText(context).apply {
                setText(value);setSelection(value.length)
                setSingleLine(true);imeOptions=EditorInfo.IME_ACTION_SEARCH
                setTextColor(colors.ink);setHintTextColor(colors.soft)
                hint="Topic, formula or question ID"
                background=null;minHeight=dp(48);textSize=16f
                setOnEditorActionListener { v,_,_->
                    getSystemService(InputMethodManager::class.java)?.hideSoftInputFromWindow(v.windowToken,0)
                    true
                }
            }
            addView(field,LinearLayout.LayoutParams(0,-2,1f))
            actionIcon(this,17,"Clear search"){field.setText("")}
        }
        val list=body.box()
        fun results(){
            list.removeAllViews()
            if(value.isBlank()){
                list.kicker("Try a search")
                listOf("Thévenin","Karnaugh","C++","Cache","Subnet","Neural network").forEach {example->
                    list.tile(example){field.setText(example);field.setSelection(example.length)}
                }
                return
            }
            val (sections,matches)=index.find(value,p.notes)
            if(sections.isNotEmpty()) {
                list.kicker("Sections")
                sections.take(4).forEach{t->list.tile("$t    ${study.bank.topics.getValue(t).title}"){open{detail(t)}}}
            }
            val unique=matches.distinctBy{it.family}
            if(matches.isEmpty()){
                list.tile("No matches","Try a shorter term or a section number such as 7.2.")
            } else {
                list.button("Practise ${minOf(10,unique.size)} matches"){practice("Search",matches,10)}
                list.kicker("${unique.size} methods  ·  ${matches.size} questions")
                unique.take(count).forEach {c->
                    list.tile(c.stem,"${c.topic}  ·  ${c.kind}"){start("Single question",listOf(c))}
                }
                if(unique.size>count)list.button("Show more",false){count+=15;results()}
            }
        }
        val refresh=Runnable{if(field.isAttachedToWindow)results()}
        field.doAfterTextChanged{
            value=it.toString()
            count=15
            field.removeCallbacks(refresh)
            field.postDelayed(refresh,160)
        }
        results()
        if(focus){
            focus=false
            field.post{
                if(field.isAttachedToWindow && field.requestFocus())
                    getSystemService(InputMethodManager::class.java)?.showSoftInput(field,InputMethodManager.SHOW_IMPLICIT)
            }
        }
    }
}
