package np.abhyas

import android.app.AlertDialog
import android.app.DatePickerDialog
import android.graphics.Typeface
import android.widget.*
import com.google.gson.Gson
import com.google.gson.JsonParser
import java.io.InputStream
import java.security.MessageDigest
import java.time.LocalDate

private val reasons=listOf("Concept gap","Formula or units","Misread","Calculation","Time pressure","Guessed")
internal fun MainActivity.classify(c:Card) {
    body.tile(p.mistakes[c.id]?.let{"Tagged   ·   $it"}?:"What tripped you up?", "Tag this question to spot patterns in Progress."){
        dialog=AlertDialog.Builder(this).setTitle("Mistake type")
            .setItems((reasons+"Clear tag").toTypedArray()){_,i->
                if(i==reasons.size)p.mistakes.remove(c.id) else p.mistakes[c.id]=reasons[i]
                save();redraw()
            }.show()
    }
}

internal fun MainActivity.prompt(c:Card) {
    val parts=c.stem.split("\n\n")
    if(parts.size>1)body.box(fill=colors.surface,stroke=colors.line,pad=14,gap=10){
        label(parts.first(),16,colors.ink)
    }
    body.label(parts.last(),if(c.stem.length>120)19 else 21,bold=true,gap=12)
}

internal fun MainActivity.scratch(c:Card) {
    val panel=LinearLayout(this).apply{orientation=LinearLayout.VERTICAL;pad(12);setBackgroundColor(colors.surface)}
    panel.label(c.stem,14,bold=true)
    if(c.figure.isNotBlank())panel.label(c.figure,13,colors.teal,gap=7).typeface=Typeface.MONOSPACE
    panel.label("Temporary working   ·   Cleared on close",12,colors.soft,gap=6)
    val canvas=Scratch(this,colors)
    panel.addView(canvas,LinearLayout.LayoutParams(-1,dp(280)).apply{topMargin=dp(10)})
    panel.box(true){
        button("Undo",false,1f){canvas.undo()};space(5)
        button("Clear",false,1f){canvas.clear()};space(5)
        button("Done",true,1f){dialog?.dismiss()}
    }
    val sheet=ScrollView(this).apply{addView(panel)}
    dialog=AlertDialog.Builder(this).setView(sheet).show()
}

internal fun MainActivity.preferences(){
    fun choose(title:String,choices:List<Int>,update:(Int)->Unit) {
        dialog=AlertDialog.Builder(this).setTitle(title).setItems(choices.map{it.toString()}.toTypedArray()){_,i->
            update(choices[i]);save();redraw()
        }.show()
    }
    body.tile("Daily goal   ·   ${p.dailyGoal} attempts","Includes learning sessions and answers in submitted mocks."){
        choose("Questions per day",listOf(5,10,15,20,30,40,60,80,100,120)){p.dailyGoal=it}
    }
    body.tile("Score target   ·   ${p.target} / 100"){
        choose("Full paper goal",listOf(50,60,70,75,80,85,90,95,100)){p.target=it}
    }
    body.tile("Full mock timer   ·   ${p.minutes} min","Applies to new full papers only."){
        choose("Minutes per paper",listOf(75,90,100,110,120,135,150,180)){p.minutes=it}
    }
    body.tile("Plan begins   ·   $firstDay","Move the 23-day calendar without losing answers."){
        DatePickerDialog(this,{_,y,m,d->
            p.startDate=LocalDate.of(y,m+1,d).toEpochDay();save();render()
        },firstDay.year,firstDay.monthValue-1,firstDay.dayOfMonth).show()
    }
    body.tile("Large study text   ·   ${if(p.large)"On" else "Off"}","Enlarge lesson and question text in addition to your Android font setting."){
        p.large=!p.large;save();redraw()
    }
}

internal fun MainActivity.privacy() {
    heading("Abhyas NEC   ·   1.0","Privacy & data")
    caption("Abhyas is an independent study tool. It does not require an account, internet access, ads or analytics. The app does not send your activity to its developer or third parties.")
    body.tile("On this device","Answers, scores, time on questions, notes, tags and preferences stay in private app storage. Scratchpad marks disappear when closed. Automatic backup and device transfer are disabled for study data.")
    body.tile("When you export","Only an explicit export writes a backup outside the app. You choose its location using Android’s file picker. A cloud folder may sync that file according to its own settings. The backup is readable, so keep it private.")
    body.tile("Retention and deletion","Your latest 50 practice sets and 80 timed papers are kept along with cumulative counters. Reset or uninstall to erase the local copy. Delete exported files separately from the folder you chose.")
    body.tile("Questions or corrections","The project is maintained at github.com/unikdahal/poc. Include the question identifier with a correction. Leave private notes and backups out of public reports.")
    body.button("Erase local study data",false) {
        ask("Clear everything on this phone?","This removes answers, notes, saved sets, active timers and settings. Export a backup first if you need one.","Continue"){
            ask("Permanently erase progress?","This cannot be undone in the app.","Erase"){
                study=Study(study.bank,Progress());colors=Palette(false);save();mainTab(0)
            }
        }
    }
}

object Backup {
    private const val FORMAT="abhyas.study/1"
    private const val LIMIT=16*1024*1024
    private val gson=Gson()
    private data class Envelope(val format:String,val data:String,val hash:String)
    private fun digest(data:String)=android.util.Base64.encodeToString(
        MessageDigest.getInstance("SHA-256").digest(data.toByteArray()),android.util.Base64.NO_WRAP)
    fun encode(p:Progress):String {
        val json=gson.toJson(p)
        return gson.toJson(Envelope(FORMAT,json,digest(json)))
    }
    fun read(input:InputStream, study:Study):Progress {
        val raw=java.io.ByteArrayOutputStream()
        val buffer=ByteArray(8192)
        while(true) {
            val count=input.read(buffer)
            if(count<0)break
            require(raw.size()+count<=LIMIT)
            raw.write(buffer,0,count)
        }
        val env=gson.fromJson(raw.toString("UTF-8"),Envelope::class.java)
        require(env.format==FORMAT && env.hash==digest(env.data))
        val root=JsonParser.parseString(env.data).asJsonObject
        require(listOf("daily","records","saved","notes","mocks","history","startDate","target","minutes","dailyGoal").all(root::has))
        val q=gson.fromJson(root,Progress::class.java)
        fun known(ids:Collection<String>)=ids.all {it in study.byId}
        require(q.startDate in -100000L..200000L && q.target in 1..100 && q.dailyGoal in 1..1000 && q.minutes in 1..360)
        require(known(q.records.keys) && known(q.notes.keys) && known(q.saved) && known(q.mistakes.keys))
        require(q.notes.values.all {it.length<=1500} && q.mistakes.values.all{it in reasons})
        require(q.daily.all{LocalDate.parse(it.key).toString()==it.key && it.value in 0..1000000})
        require(q.dailyHits.all{it.value in 0..(q.daily[it.key]?:0)})
        require(q.records.values.all{it.correct in 0..it.attempts && it.streak in 0..5 && it.due in 0..9000000000000L})
        require(q.history.size<=50 && q.mocks.size<=80)
        fun validate(s:Session,mock:Boolean,active:Boolean) {
            require(s.mock==mock && (s.finished==0L)==active)
            require(s.title.length<300 && s.index in s.ids.indices && known(s.ids) && s.ids.distinct().size==s.ids.size)
            require(if(mock)s.ids.size in listOf(20,100) else s.ids.size in 1..100)
            require(s.end in 0..9000000000000L && s.started>0)
            require(s.picks.all{it.key in s.ids && it.value in (if(mock)0 else -1)..3})
            require(s.ids.containsAll(s.flags+s.hints+s.unsure) && s.elapsed.all{it.key in s.ids && it.value>=0})
            require(s.eliminated.all{entry->entry.key in s.ids && entry.value.all{it in 0..3}})
            require((s.draft?:0) in 0..3)
            if(!mock)require(q.records.keys.containsAll(s.picks.keys))
        }
        q.mocks.forEach{validate(it,true,false)}
        q.history.forEach{validate(it,false,false)}
        q.recent?.let{validate(it,false,false)}
        q.exam?.let{validate(it,true,true)}
        q.practice?.let{validate(it,false,true)}
        return q
    }
}
